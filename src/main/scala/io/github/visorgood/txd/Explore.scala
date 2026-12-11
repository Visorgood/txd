// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd

import cats.effect.std.{Queue, Supervisor}
import cats.effect.{Fiber, IO, Ref, Resource, Unique}
import cats.syntax.all.*
import fs2.Stream
import io.github.visorgood.txd.Render.lines
import org.apache.iceberg.catalog.{Catalog, Namespace, SupportsNamespaces, TableIdentifier}

/** What `explore` needs from a terminal: input to read, and somewhere to draw.
  *
  * A trait so the loop can be driven by a scripted screen in tests; `Tui` is the real one.
  */
trait Screen:
  /** Keys and resizes, as they happen. */
  def messages: Stream[IO, Msg]
  def draw(state: Explorer): IO[Unit]

/** Runs `explore`: the loop that folds messages through [[Explorer.update]], and the loads.
  *
  * The loop in one line: `messages → update → (state, cmds) → run cmds, draw state`. Results of
  * the loads come back as messages on the same stream, so the state is only ever changed by
  * `update`, on one fiber, one message at a time — no locks, and no state shared with a load.
  */
object Explore:

  /** Polls for input this often, so stopping the loop never waits long on a blocked read. */
  val PollMs = 100

  def run(ref: CatalogRef): IO[Explorer] =
    // The catalog opens before the screen does, so a wrong warehouse or an unreachable catalog
    // is reported on the ordinary terminal rather than flashed on an alternate screen.
    Resource
      .fromAutoCloseable(IO.blocking(Iceberg.open(ref)))
      .flatMap(catalog => Tui.screen.map(catalog -> _))
      .use((catalog, screen) => loop(ref, catalog, screen))

  def loop(ref: CatalogRef, catalog: Catalog & SupportsNamespaces, screen: Screen): IO[Explorer] =
    // Every load runs under the supervisor, so leaving `explore` cancels whatever is still in
    // flight instead of letting it outlive the catalog it reads from.
    Supervisor[IO](await = false).use { supervisor =>
      for
        results <- Queue.unbounded[IO, Msg]
        inFlight <- Ref.of[IO, Map[Source[?], (Unique.Token, Fiber[IO, Throwable, Unit])]](Map.empty)
        loader = Loader(ref, catalog, results, supervisor, inFlight)
        (initial, cmds) = Explorer.start(ref)
        _ <- screen.draw(initial)
        _ <- cmds.traverse_(loader.run)
        last <- Stream
          .fromQueueUnterminated(results)
          .merge(screen.messages)
          .evalScan(initial) { (state, msg) =>
            val (next, cmds) = Explorer.update(state, msg)
            cmds.traverse_(loader.run) *> screen.draw(next).as(next)
          }
          .takeThrough(_.running)
          .compile
          .lastOrError
      yield last
    }

  /** Runs the [[Cmd]] values `update` asks for. Each load ends by offering a message. */
  private final class Loader(
      ref: CatalogRef,
      catalog: Catalog & SupportsNamespaces,
      results: Queue[IO, Msg],
      supervisor: Supervisor[IO],
      inFlight: Ref[IO, Map[Source[?], (Unique.Token, Fiber[IO, Throwable, Unit])]]
  ):

    def run(cmd: Cmd): IO[Unit] = cmd match
      case Cmd.Load(source) => load(source)
      case Cmd.Cancel(source) =>
        // The cancel itself runs in the background: it waits for the load to stop, and the loop
        // must not wait with it.
        inFlight
          .modify(running => (running - source, running.get(source)))
          .flatMap(_.traverse_((_, fiber) => supervisor.supervise(fiber.cancel)))

    /** Typed by the source: `A` is whatever this source yields, and so is the message's answer.
      *
      * Interruptible, not blocking: cancelling interrupts the thread, which stops a read from
      * local files at once. A socket read inside Iceberg's HTTP client ignores the interrupt and
      * finishes; its answer is then dropped by the cancelled fiber, never shown.
      */
    private def load[A](source: Source[A]): IO[Unit] =
      val answer = IO.interruptible(fetch(source)).attempt
      val offer = answer.flatMap(result => results.offer(Msg.Loaded(source, result.left.map(failure(source)))))
      for
        token <- IO.unique
        // Removes its own entry only. A cancelled load can finish after a newer load of the
        // same source has registered, and must not unregister that one.
        fiber <- supervisor.supervise(offer.guarantee(inFlight.update(forget(source, token))))
        _ <- inFlight.update(_.updated(source, token -> fiber))
      yield ()

    private def forget(source: Source[?], token: Unique.Token)(
        running: Map[Source[?], (Unique.Token, Fiber[IO, Throwable, Unit])]
    ) =
      if running.get(source).exists(_._1 == token) then running - source else running

    /** The read behind each source. In each branch the compiler knows `A` from the case — that
      * `Files` yields `TableFiles` — so no branch needs a cast and none can return the wrong thing.
      */
    private def fetch[A](source: Source[A]): A = source match
      case Source.Listing(namespace) => Iceberg.list(catalog, namespace.fold(Namespace.empty)(Main.parseNamespace))
      case Source.Description(table) => Iceberg.describe(catalog, TableIdentifier.parse(table))
      case Source.History(table) => Iceberg.snapshots(catalog, TableIdentifier.parse(table))
      case Source.Refs(table) => Iceberg.refs(catalog, TableIdentifier.parse(table))
      case Source.Files(table) => Iceberg.files(catalog, TableIdentifier.parse(table))
      case Source.Footer(table, path) => Parquet.footer(catalog.loadTable(TableIdentifier.parse(table)).io, path)

    /** The failure as the equivalent CLI command would report it — same words, same advice.
      *
      * Files and footers have no command of their own yet; `describe` names the table the same
      * way, so a missing table or unreadable storage is reported as it would be there.
      */
    private def failure(source: Source[?])(error: Throwable): List[String] =
      val invocation = source match
        case Source.Listing(namespace) => Invocation.Ls(ref, namespace, 0)
        case Source.Description(table) => Invocation.Describe(ref, table)
        case Source.History(table) => Invocation.Snapshots(ref, table, 0)
        case Source.Refs(table) => Invocation.Refs(ref, table, 0)
        case Source.Files(table) => Invocation.Describe(ref, table)
        case Source.Footer(table, _) => Invocation.Describe(ref, table)
      Failure.from(error, invocation).lines
