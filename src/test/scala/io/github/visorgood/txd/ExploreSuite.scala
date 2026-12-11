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
  private val impressions = Node.Table("prod.events.impressions")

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

  private def listed(node: Node)(state: Explorer) = state.listings.get(node).exists(_.isInstanceOf[Loadable.Loaded[?]])
  private def loaded(node: Node)(state: Explorer) = state.details.get(node).exists(_.isInstanceOf[Loadable.Loaded[?]])
  private def on(node: Node)(state: Explorer) = state.selected == node

  /** Down to `prod.events`, open it, and stop on `clicks`. */
  private val toClicks = List(
    Step(listed(Node.Warehouse), Key.Down),
    Step(on(prod), Key.Right),
    Step(listed(prod), Key.Down),
    Step(on(events), Key.Right),
    Step(listed(events), Key.Down)
  )

  private val warehouse = ResourceFunFixture(
    Resource.make(IO.blocking(Warehouse.createTemporary()))(dir => IO.blocking(Warehouse.deleteRecursively(dir)))
  )

  private def local(dir: Path): CatalogRef = CatalogRef(dir.toString, None)

  // -- browsing --------------------------------------------------------------

  warehouse.test("a table's description and history load as the user walks down to them") { dir =>
    val script = toClicks ++ List(
      Step(loaded(clicks), Key.Right),
      Step(on(clicks), Key.Down),
      Step(loaded(Node.Snapshots(clicksName)), Key.Quit)
    )
    explore(local(dir), Resource.fromAutoCloseable(IO.blocking(Warehouse.open(dir))), script*).map { last =>
      assertEquals(last.running, false)
      val described = last.details(clicks).asInstanceOf[Loadable.Loaded[List[String]]].value
      assertEquals(described.head, "prod.events.clicks")
      val history = last.details(Node.Snapshots(clicksName)).asInstanceOf[Loadable.Loaded[List[String]]].value
      assertEquals(history.size, 3, "a header and the fixture's two commits")
    }
  }

  warehouse.test("the same walk works against a REST catalog") { dir =>
    val server = Resource.make(IO.blocking(RestCatalog.start(dir, "demo")))(s => IO.blocking(s.close()))
    server.use { rest =>
      val script = toClicks :+ Step(loaded(clicks), Key.Quit)
      explore(rest.ref, Resource.fromAutoCloseable(IO.blocking(Iceberg.open(rest.ref))), script*).map { last =>
        assert(loaded(clicks)(last), last.details.toString)
      }
    }
  }

  // -- cancellation ----------------------------------------------------------

  warehouse.test("moving off a table mid-load interrupts the load, and its answer never lands") { dir =>
    val interrupted = new AtomicBoolean(false)
    val slow = Resource.fromAutoCloseable(IO.blocking(SlowCatalog.open(dir, clicksName, interrupted)))
    val script = toClicks ++ List(
      // Down again while `clicks` is still loading: the load is cancelled, `impressions` starts.
      Step(state => on(clicks)(state) && state.details.get(clicks).contains(Loadable.Loading), Key.Down),
      // Quit only once the interrupt has happened. Leaving would interrupt the load anyway — the
      // supervisor cancels what is left — so waiting for it here is what proves it was `Cancel`.
      Step(state => loaded(impressions)(state) && interrupted.get, Key.Quit)
    )
    explore(local(dir), slow, script*).map { last =>
      assertEquals(last.details.get(clicks), None)
      assert(loaded(impressions)(last))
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
