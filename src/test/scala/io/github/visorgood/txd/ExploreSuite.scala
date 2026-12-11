// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd

import cats.effect.std.Queue
import cats.effect.{IO, Ref, Resource}
import fs2.Stream
import munit.CatsEffectSuite
import org.apache.hadoop.conf.Configuration
import org.apache.iceberg.Table
import org.apache.iceberg.catalog.TableIdentifier
import org.apache.iceberg.hadoop.HadoopCatalog

import java.nio.file.Path
import java.util.concurrent.atomic.AtomicBoolean
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

/** The real loop — fibers, queue, cancellation — driven by a scripted screen instead of a person.
  *
  * The script waits for what a person would wait for: each step fires only once the state it
  * was drawn in satisfies its condition, so the tests do not depend on how fast a load is.
  */
class ExploreSuite extends CatsEffectSuite:

  private val prod = Node.Namespace("prod")
  private val events = Node.Namespace("prod.events")
  // A plain name too: an enum case constructor is typed as the enum, so `.name` is not on it.
  private val clicksName = "prod.events.clicks"
  private val clicks = Node.Table(clicksName)
  private val impressionsName = "prod.events.impressions"

  /** A step of the script: once a drawn state satisfies `when`, press `key`. */
  private case class Step(when: Explorer => Boolean, key: Key)

  /** A screen that presses keys by script and keeps every state it was asked to draw. */
  private final class ScriptedScreen(keys: Queue[IO, Msg], script: Ref[IO, List[Step]]) extends Screen:
    // A redraw every 20 ms as well, so a condition that turns true between messages — a thread
    // being interrupted, say — is still seen without waiting for the next key or load.
    def messages: Stream[IO, Msg] =
      Stream.fromQueueUnterminated(keys).merge(Stream.awakeEvery[IO](20.millis).as(Msg.Redraw))
    def draw(state: Explorer): IO[Unit] =
      script.modify {
        case Step(when, key) :: rest if when(state) => (rest, keys.offer(Msg.Pressed(key)))
        case pending => (pending, IO.unit)
      }.flatten

  private def explore(ref: CatalogRef, catalog: Resource[IO, CatalogLike], script: Step*): IO[Explorer] =
    catalog.use { opened =>
      for
        keys <- Queue.unbounded[IO, Msg]
        steps <- Ref.of[IO, List[Step]](script.toList)
        last <- Explore.loop(ref, opened, ScriptedScreen(keys, steps)).timeout(30.seconds)
      yield last
    }

  private type CatalogLike = org.apache.iceberg.catalog.Catalog & org.apache.iceberg.catalog.SupportsNamespaces

  private def listed(namespace: Option[String])(state: Explorer) = loaded(Source.Listing(namespace))(state)
  private def loaded(source: Source[?])(state: Explorer) =
    state.loads(source).exists(_.isInstanceOf[Loadable.Loaded[?]])
  private def failed(source: Source[?])(state: Explorer) =
    state.loads(source).exists(_.isInstanceOf[Loadable.Failed[?]])
  private def on(node: Node)(state: Explorer) = state.selected == node
  private def description(table: String) = Source.Description(table)

  /** Down to `prod.events`, open it, and stop on `clicks`. */
  private val toClicks = List(
    Step(listed(None), Key.Down),
    Step(on(prod), Key.Right),
    Step(listed(Some("prod")), Key.Down),
    Step(on(events), Key.Right),
    Step(listed(Some("prod.events")), Key.Down)
  )

  private val warehouse = ResourceFunFixture(
    Resource.make(IO.blocking(Warehouse.createTemporary()))(dir => IO.blocking(Warehouse.deleteRecursively(dir)))
  )

  private def local(dir: Path): CatalogRef = CatalogRef(dir.toString, None)

  // -- browsing --------------------------------------------------------------

  warehouse.test("a table's description, files and history load as the user walks down to them") { dir =>
    val script = toClicks ++ List(
      Step(loaded(description(clicksName)), Key.Right),
      Step(on(clicks), Key.Right),
      Step(loaded(Source.Files(clicksName)), Key.Down),
      Step(loaded(Source.History(clicksName)), Key.Quit)
    )
    explore(local(dir), Resource.fromAutoCloseable(IO.blocking(Warehouse.open(dir))), script*).map { last =>
      assertEquals(last.running, false)
      assertEquals(last.loaded(description(clicksName)).map(_.name), Some("prod.events.clicks"))
      assertEquals(last.loaded(Source.Files(clicksName)).map(_.partitions.size), Some(2))
      assertEquals(last.loaded(Source.History(clicksName)).map(_.size), Some(2), "the fixture's two commits")
    }
  }

  warehouse.test("the walk goes on below a table, through real Parquet files, down to one column chunk") { dir =>
    val table = "staging.pageviews"
    def files = Source.Files(table)
    def de(state: Explorer) = state.loaded(files).flatMap(_.files.find(_.name == "de.parquet")).map(_.path)
    def footerOf(state: Explorer) = de(state).exists(path => loaded(Source.Footer(table, path))(state))
    def at(kind: Node => Boolean)(state: Explorer) = kind(state.selected)
    val script = List(
      Step(listed(None), Key.End), // staging, the last row
      Step(on(Node.Namespace("staging")), Key.Right),
      Step(listed(Some("staging")), Key.Right), // into events_v3, the first table
      Step(on(Node.Table("staging.events_v3")), Key.Down),
      Step(on(Node.Table(table)), Key.Right), // open the table
      Step(state => on(Node.Table(table))(state) && state.expanded(Node.Table(table)), Key.Right), // into partitions
      Step(on(Node.Partitions(table)), Key.Right), // open them
      Step(state => loaded(files)(state) && state.expanded(Node.Partitions(table)), Key.Right), // country=DE
      Step(at { case Node.Partition(_, key) => key.path == "country=DE"; case _ => false }, Key.Right),
      Step(state => state.expanded(state.selected), Key.Right), // into de.parquet
      Step(footerOf, Key.Right), // open it: its row groups
      Step(state => footerOf(state) && state.expanded(state.selected), Key.Right), // row group 0
      Step(at { case Node.RowGroup(_, _, 0) => true; case _ => false }, Key.Right),
      Step(state => state.expanded(state.selected), Key.Right), // column chunk `id`
      Step(at { case Node.ColumnChunk(_, _, 0, "id") => true; case _ => false }, Key.Quit)
    )
    explore(local(dir), Resource.fromAutoCloseable(IO.blocking(Warehouse.open(dir))), script*).map { last =>
      assertEquals(last.selected, Node.ColumnChunk(table, de(last).get, 0, "id"))
      val shown = last.panel.tabs.flatMap(tab => View.lines(tab, 120).map(View.plain))
      assert(shown.exists(_.startsWith("  bloom filter")), shown.mkString("\n"))
      assert(!shown.exists(_.contains("bloom filter  none")), shown.mkString("\n"))
    }
  }

  warehouse.test("the same walk works against a REST catalog") { dir =>
    val server = Resource.make(IO.blocking(RestCatalog.start(dir, "demo")))(s => IO.blocking(s.close()))
    server.use { rest =>
      val script = toClicks :+ Step(loaded(description(clicksName)), Key.Quit)
      explore(rest.ref, Resource.fromAutoCloseable(IO.blocking(Iceberg.open(rest.ref))), script*).map { last =>
        assert(loaded(description(clicksName))(last), last.loads.toString)
      }
    }
  }

  warehouse.test("over REST, files need storage: the test server has none, and the panel says what failed") { dir =>
    val server = Resource.make(IO.blocking(RestCatalog.start(dir, "demo")))(s => IO.blocking(s.close()))
    server.use { rest =>
      val script = toClicks ++ List(
        Step(loaded(description(clicksName)), Key.Right),
        Step(on(clicks), Key.Right),
        Step(failed(Source.Files(clicksName)), Key.Quit)
      )
      explore(rest.ref, Resource.fromAutoCloseable(IO.blocking(Iceberg.open(rest.ref))), script*).map { last =>
        assertEquals(last.selected, Node.Partitions(clicksName))
        val shown = View.lines(last.panel.tabs.head, 200).map(View.plain)
        assertEquals(shown.head, "error: unexpected UnsupportedOperationException")
        assert(shown(1).contains("a read command touched storage"), shown.mkString("\n"))
      }
    }
  }

  // -- cancellation ----------------------------------------------------------

  warehouse.test("moving off a table mid-load interrupts the load, and its answer never lands") { dir =>
    val interrupted = new AtomicBoolean(false)
    val slow = Resource.fromAutoCloseable(IO.blocking(SlowCatalog.open(dir, clicksName, interrupted)))
    val script = toClicks ++ List(
      // Down again while `clicks` is still loading: the load is cancelled, `impressions` starts.
      Step(state => on(clicks)(state) && state.loads(description(clicksName)).contains(Loadable.Loading), Key.Down),
      // Quit only once the interrupt has happened. Leaving would interrupt the load anyway — the
      // supervisor cancels what is left — so waiting for it here is what proves it was `Cancel`.
      Step(state => loaded(description(impressionsName))(state) && interrupted.get, Key.Quit)
    )
    explore(local(dir), slow, script*).map { last =>
      assertEquals(last.loads(description(clicksName)), None)
      assert(loaded(description(impressionsName))(last))
    }
  }

  /** A HadoopCatalog that never finishes loading one table unless the thread is interrupted. */
  private final class SlowCatalog(slowTable: String, interrupted: AtomicBoolean) extends HadoopCatalog:
    override def loadTable(id: TableIdentifier): Table =
      if id.toString == slowTable then
        try Thread.sleep(60_000)
        catch
          case stopped: InterruptedException =>
            interrupted.set(true)
            throw stopped
      super.loadTable(id)

  private object SlowCatalog:
    def open(dir: Path, slowTable: String, interrupted: AtomicBoolean): SlowCatalog =
      val catalog = SlowCatalog(slowTable, interrupted)
      catalog.setConf(new Configuration())
      catalog.initialize("slow", Map("warehouse" -> dir.toString).asJava)
      catalog
