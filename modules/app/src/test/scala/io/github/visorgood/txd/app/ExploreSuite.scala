// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.app

import io.github.visorgood.txd.*
import io.github.visorgood.txd.explore.*
import cats.effect.std.Queue
import cats.effect.{IO, Ref, Resource}
import fs2.Stream
import io.github.visorgood.txd.iceberg.*
import io.github.visorgood.txd.parquet.ParquetNode
import munit.CatsEffectSuite
import org.apache.hadoop.conf.Configuration
import org.apache.iceberg.Table
import org.apache.iceberg.catalog.TableIdentifier
import org.apache.iceberg.hadoop.HadoopCatalog

import java.nio.file.Path
import java.util.concurrent.atomic.AtomicBoolean
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

/** The real loop – fibers, queue, cancellation – over every real module, driven by a scripted
  * screen instead of a person.
  *
  * The script waits for what a person would wait for: each step fires only once the state it
  * was drawn in satisfies its condition, so the tests do not depend on how fast a load is.
  * Conditions name places by what they are called, since the nodes hold a session that only
  * exists once the loop has started.
  */
class ExploreSuite extends CatsEffectSuite:

  private val clicksName = "prod.events.clicks"
  private val impressionsName = "prod.events.impressions"

  /** A step of the script: once a drawn state satisfies `when`, press `key`. */
  private case class Step(when: Explorer => Boolean, key: Key)

  /** A screen that presses keys by script and keeps every state it was asked to draw. */
  private final class ScriptedScreen(keys: Queue[IO, Msg], script: Ref[IO, List[Step]]) extends Screen:
    // A redraw every 20 ms as well, so a condition that turns true between messages – a thread
    // being interrupted, say – is still seen without waiting for the next key or load.
    def messages: Stream[IO, Msg] =
      Stream.fromQueueUnterminated(keys).merge(Stream.awakeEvery[IO](20.millis).as(Msg.Redraw))
    def draw(state: Explorer): IO[Unit] =
      script.modify {
        case Step(when, key) :: rest if when(state) => (rest, keys.offer(Msg.Pressed(key)))
        case pending => (pending, IO.unit)
      }.flatten

  /** Runs `explore` as `Main` does, on a scripted screen instead of the terminal. */
  private def explore(ref: CatalogRef, script: Step*): IO[Explorer] =
    for
      keys <- Queue.unbounded[IO, Msg]
      steps <- Ref.of[IO, List[Step]](script.toList)
      last <- Main.explore(ref, Resource.pure(ScriptedScreen(keys, steps))).timeout(30.seconds)
    yield last

  /** The same loop over a catalog of the test's own, with every real module behind it. */
  private def explore(catalog: Resource[IO, CatalogConnection], script: Step*): IO[Explorer] =
    catalog.use { opened =>
      for
        keys <- Queue.unbounded[IO, Msg]
        steps <- Ref.of[IO, List[Step]](script.toList)
        root = CatalogRoot(Session(opened, Modules.registry))
        last <- Explore.loop(root, ScriptedScreen(keys, steps)).timeout(30.seconds)
      yield last
    }

  // -- what the conditions ask: by name, through the session the root holds --------

  private def session(state: Explorer): Session = state.root match
    case CatalogRoot(session) => session
    case other => fail(s"not rooted at a catalog: ${other.toString}")

  private def loaded(source: Source[?])(state: Explorer) =
    state.loads(source).exists(_.isInstanceOf[Loadable.Loaded[?]])
  private def failed(source: Source[?])(state: Explorer) =
    state.loads(source).exists(_.isInstanceOf[Loadable.Failed[?]])

  private def listed(namespace: Option[String])(state: Explorer) =
    loaded(Listing(session(state), namespace.fold(Namespace.root)(Namespace.parse)))(state)
  private def opening(table: String)(state: Explorer) = Opened(session(state), TableName.parse(table))

  /** The table, once opened: what every source below it is keyed by. */
  private def table(name: String)(state: Explorer): Option[IcebergTable] =
    state.loads.loaded(opening(name)(state)).collect { case opened: IcebergTable => opened }

  private def described(name: String)(state: Explorer) =
    table(name)(state).exists(opened => loaded(IcebergSource.Description(opened))(state))
  private def indexed(name: String)(state: Explorer) =
    table(name)(state).exists(opened => loaded(IcebergSource.Partitions(opened))(state))
  private def history(name: String)(state: Explorer) =
    table(name)(state).flatMap(opened => state.loads.loaded(IcebergSource.History(opened)))

  private def at(place: PartialFunction[Node, Boolean])(state: Explorer) = place.applyOrElse(state.selected, _ => false)
  private def onTable(name: String) = at { case TableNode(_, table) => table.toString == name }
  private def onNamespace(name: String) = at { case NamespaceNode(_, namespace) => namespace.toString == name }

  /** Down to `prod.events`, open it, and stop on `clicks`. */
  private val toClicks = List(
    Step(listed(None), Key.Down),
    Step(onNamespace("prod"), Key.Right),
    Step(listed(Some("prod")), Key.Down),
    Step(onNamespace("prod.events"), Key.Right),
    Step(listed(Some("prod.events")), Key.Down)
  )

  private val warehouse = ResourceFunFixture(
    Resource.make(IO.blocking(Warehouse.createTemporary()))(dir => IO.blocking(Warehouse.deleteRecursively(dir)))
  )

  private def local(dir: Path): CatalogRef = CatalogRef.at(dir.toString)

  // -- browsing --------------------------------------------------------------

  warehouse.test("a table's description, files and history load as the user walks down to them") { dir =>
    val script = toClicks ++ List(
      Step(described(clicksName), Key.Right),
      Step(onTable(clicksName), Key.Right), // into its health, then metadata, the first layer
      Step(at { case IcebergNode.Health(_) => true }, Key.Down), // past its health, first
      Step(at { case IcebergNode.Metadata(_) => true }, Key.Down),
      Step(state => history(clicksName)(state).isDefined, Key.Down), // snapshots, then manifests
      Step(at { case IcebergNode.Manifests(_) => true }, Key.Down),
      Step(indexed(clicksName), Key.Quit) // partitions
    )
    explore(local(dir), script*).map { last =>
      val opened = table(clicksName)(last).get
      assertEquals(last.running, false)
      assertEquals(last.loads.loaded(IcebergSource.Description(opened)).map(_.name), Some("prod.events.clicks"))
      assertEquals(last.loads.loaded(IcebergSource.Partitions(opened)).map(_.partitions.size), Some(2))
      assertEquals(history(clicksName)(last).map(_.size), Some(2), "the fixture's two commits")
    }
  }

  warehouse.test("a table's directory, with no catalog, is the one table listed, and walks down to its files") { dir =>
    val script = List(
      Step(listed(None), Key.Down),
      Step(described("pageviews"), Key.Right), // open it
      Step(onTable("pageviews"), Key.Right), // into its health, metadata, then down to partitions
      Step(at { case IcebergNode.Health(_) => true }, Key.Down), // past its health, first
      Step(at { case IcebergNode.Metadata(_) => true }, Key.Down),
      Step(at { case IcebergNode.Snapshots(_) => true }, Key.Down),
      Step(at { case IcebergNode.Manifests(_) => true }, Key.Down),
      Step(indexed("pageviews"), Key.Quit)
    )
    explore(local(dir.resolve("staging/pageviews")), script*).map { last =>
      val opened = table("pageviews")(last).get
      assertEquals(last.loads.loaded(IcebergSource.Partitions(opened)).map(_.partitions.size), Some(3))
    }
  }

  warehouse.test("the walk goes on below a table, through real Parquet files, down to one column chunk") { dir =>
    val name = "staging.pageviews"
    val deKey = PartitionKey(0, PartitionTuple(Vector("DE")))
    def de(state: Explorer) =
      for
        opened <- table(name)(state)
        files <- state.loads.loaded(IcebergSource.Partition(opened, deKey))
        row <- files.files.find(_.name == "de.parquet")
      yield opened -> row
    // Everything the file needs – its partition, its metrics, and what its format reads first,
    // for Parquet its footer – has answered.
    def footerOf(state: Explorer) =
      de(state).exists { (opened, row) =>
        val needs = IcebergNode.ContentFile(opened, deKey, row.path).needs(state.loads)
        needs.size > 3 && needs.forall(loaded(_)(state))
      }
    val script = List(
      Step(listed(None), Key.End), // staging, the last row
      Step(onNamespace("staging"), Key.Right),
      Step(listed(Some("staging")), Key.Right), // into events_v3, the first table
      Step(onTable("staging.events_v3"), Key.Down),
      Step(onTable(name), Key.Right), // open the table
      Step(state => onTable(name)(state) && state.children(state.selected).nonEmpty, Key.Right), // into its health
      Step(at { case IcebergNode.Health(_) => true }, Key.Down), // past its health, first
      Step(at { case IcebergNode.Metadata(_) => true }, Key.Down),
      Step(at { case IcebergNode.Snapshots(_) => true }, Key.Down),
      Step(at { case IcebergNode.Manifests(_) => true }, Key.Down),
      Step(at { case IcebergNode.Partitions(_) => true }, Key.Right), // open them
      Step(state => indexed(name)(state) && state.expanded(state.selected), Key.Right), // spec 0, of two
      Step(at { case IcebergNode.SpecPartitions(_, 0) => true }, Key.Right), // open it
      Step(state => state.expanded(state.selected), Key.Right), // country=DE
      Step(at { case IcebergNode.Partition(_, key) => key == deKey }, Key.Right),
      // Its files are read when it is selected; → steps in once they are listed.
      Step(state => state.expanded(state.selected) && state.children(state.selected).nonEmpty, Key.Right),
      Step(footerOf, Key.Right), // open it: its row groups
      Step(state => footerOf(state) && state.expanded(state.selected), Key.Right), // row group 0
      Step(at { case ParquetNode.RowGroup(_, 0) => true }, Key.Right),
      Step(state => state.expanded(state.selected), Key.Right), // column chunk `id`
      Step(at { case ParquetNode.ColumnChunk(_, 0, "id") => true }, Key.Quit)
    )
    explore(local(dir), script*).map { last =>
      last.selected match
        case ParquetNode.ColumnChunk(file, 0, "id") => assertEquals(Some(file.path), de(last).map(_._2.path))
        case other => fail(s"stopped on ${other.toString}")
      val shown = last.panel.tabs.flatMap(tab => View.lines(tab, 120).map(View.plain))
      assert(shown.exists(_.startsWith("  bloom filter")), shown.mkString("\n"))
      assert(!shown.exists(_.contains("bloom filter  none")), shown.mkString("\n"))
      assert(shown.exists(_.matches("  field id +1  id, long")), shown.mkString("\n"))
    }
  }

  warehouse.test("the same walk works against a REST catalog") { dir =>
    val server = Resource.make(IO.blocking(RestCatalog.start(dir, "demo")))(s => IO.blocking(s.close()))
    server.use { rest =>
      val script = toClicks :+ Step(described(clicksName), Key.Quit)
      explore(rest.ref, script*).map(last => assert(described(clicksName)(last), last.loads.toString))
    }
  }

  warehouse.test("over REST, files need storage: the test server has none, and the panel says what failed") { dir =>
    val server = Resource.make(IO.blocking(RestCatalog.start(dir, "demo")))(s => IO.blocking(s.close()))
    server.use { rest =>
      def filesFailed(state: Explorer) =
        table(clicksName)(state).exists(t => failed(IcebergSource.Partitions(t))(state))
      val script = toClicks ++ List(
        Step(described(clicksName), Key.Right),
        Step(onTable(clicksName), Key.Right), // into its health
        Step(at { case IcebergNode.Health(_) => true }, Key.Down), // past its health, first
        Step(at { case IcebergNode.Metadata(_) => true }, Key.Down),
        Step(at { case IcebergNode.Snapshots(_) => true }, Key.Down),
        Step(at { case IcebergNode.Manifests(_) => true }, Key.Down), // partitions
        Step(filesFailed, Key.Quit)
      )
      explore(rest.ref, script*).map { last =>
        assert(at { case IcebergNode.Partitions(_) => true }(last), last.selected.toString)
        val shown = View.lines(last.panel.tabs.head, 200).map(View.plain)
        assertEquals(shown.head, "error: unexpected UnsupportedOperationException")
        assert(shown(1).contains("a read command touched storage"), shown.mkString("\n"))
      }
    }
  }

  // -- cancellation ----------------------------------------------------------

  warehouse.test("moving off a table mid-load interrupts the load, and its answer never lands") { dir =>
    val started, interrupted = new AtomicBoolean(false)
    val slow = Resource.fromAutoCloseable(
      IO.blocking(IcebergConnection(local(dir), SlowCatalog.open(dir, clicksName, started, interrupted)))
    )
    def opening(state: Explorer) =
      state.loads(Opened(session(state), TableName.parse(clicksName))).contains(Loadable.Loading)
    val script = toClicks ++ List(
      // Down again once `clicks` has begun to open – past the wait every load starts with – and
      // while it still is: the load is cancelled, `impressions` starts.
      Step(state => onTable(clicksName)(state) && opening(state) && started.get, Key.Down),
      // Quit only once the interrupt has happened. Leaving would interrupt the load anyway – the
      // supervisor cancels what is left – so waiting for it here is what proves it was `Cancel`.
      Step(state => described(impressionsName)(state) && interrupted.get, Key.Quit)
    )
    explore(slow, script*).map { last =>
      assertEquals(last.loads(Opened(session(last), TableName.parse(clicksName))), None)
      assert(described(impressionsName)(last))
    }
  }

  warehouse.test("quitting mid-read does not wait for a read that ignores interrupts: closing the catalog ends it") {
    dir =>
      val started, ended = new AtomicBoolean(false)
      val deaf = Resource.fromAutoCloseable(
        IO.blocking(IcebergConnection(local(dir), DeafCatalog.open(dir, clicksName, started, ended)))
      )
      def opening(state: Explorer) =
        state.loads(Opened(session(state), TableName.parse(clicksName))).contains(Loadable.Loading)
      // Before, leaving waited for the read, and the read for the catalog to close: the test timed out.
      val script = toClicks :+ Step(state => onTable(clicksName)(state) && opening(state) && started.get, Key.Quit)
      for
        last <- explore(deaf, script*)
        // The read, abandoned, ends once the catalog is closed – after `explore` has returned.
        _ <- IO.blocking(while !ended.get do Thread.sleep(10)).timeout(5.seconds)
      yield assert(!last.running)
  }

  /** A HadoopCatalog whose load of one table ignores interrupts and ends only once it is closed:
    * a socket read, as far as the loop can tell.
    */
  private final class DeafCatalog(slowTable: String, started: AtomicBoolean, ended: AtomicBoolean)
      extends HadoopCatalog:
    private val closed = new AtomicBoolean(false)
    override def loadTable(id: TableIdentifier): Table =
      if id.toString == slowTable then
        started.set(true)
        while !closed.get do
          try Thread.sleep(10)
          catch case _: InterruptedException => ()
        ended.set(true)
        throw java.net.SocketException("closed")
      super.loadTable(id)
    override def close(): Unit =
      closed.set(true)
      super.close()

  private object DeafCatalog:
    def open(dir: Path, slowTable: String, started: AtomicBoolean, ended: AtomicBoolean): DeafCatalog =
      val catalog = DeafCatalog(slowTable, started, ended)
      catalog.setConf(new Configuration())
      catalog.initialize("deaf", Map("warehouse" -> dir.toString).asJava)
      catalog

  /** A HadoopCatalog that never finishes loading one table unless the thread is interrupted. */
  private final class SlowCatalog(slowTable: String, started: AtomicBoolean, interrupted: AtomicBoolean)
      extends HadoopCatalog:
    override def loadTable(id: TableIdentifier): Table =
      if id.toString == slowTable then
        started.set(true)
        try Thread.sleep(60_000)
        catch
          case stopped: InterruptedException =>
            interrupted.set(true)
            throw stopped
      super.loadTable(id)

  private object SlowCatalog:
    def open(dir: Path, slowTable: String, started: AtomicBoolean, interrupted: AtomicBoolean): SlowCatalog =
      val catalog = SlowCatalog(slowTable, started, interrupted)
      catalog.setConf(new Configuration())
      catalog.initialize("slow", Map("warehouse" -> dir.toString).asJava)
      catalog
