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
        inFlight <- Ref.of[IO, Map[Node, (Unique.Token, Fiber[IO, Throwable, Unit])]](Map.empty)
        loads = Loads(ref, catalog, results, supervisor, inFlight)
        (initial, cmds) = Explorer.start(ref)
        _ <- screen.draw(initial)
        _ <- cmds.traverse_(loads.run)
        last <- Stream
          .fromQueueUnterminated(results)
          .merge(screen.messages)
          .evalScan(initial) { (state, msg) =>
            val (next, cmds) = Explorer.update(state, msg)
            cmds.traverse_(loads.run) *> screen.draw(next).as(next)
          }
          .takeThrough(_.running)
          .compile
          .lastOrError
      yield last
    }

  /** Runs the [[Cmd]] values `update` asks for. Each load ends by offering a message. */
  private final class Loads(
      ref: CatalogRef,
      catalog: Catalog & SupportsNamespaces,
      results: Queue[IO, Msg],
      supervisor: Supervisor[IO],
      inFlight: Ref[IO, Map[Node, (Unique.Token, Fiber[IO, Throwable, Unit])]]
  ):

    def run(cmd: Cmd): IO[Unit] = cmd match
      case Cmd.LoadListing(node) =>
        val listing = IO.blocking(Iceberg.list(catalog, namespaceOf(node))).attempt
        supervisor
          .supervise(listing.flatMap(result => results.offer(Msg.Listed(node, result.left.map(failure(node))))))
          .void

      case Cmd.LoadDetails(node) =>
        // Interruptible, not blocking: cancelling interrupts the thread, which stops a read from
        // local files at once. A socket read inside Iceberg's HTTP client ignores the interrupt
        // and finishes; its answer is then dropped by the cancelled fiber, never shown.
        val details = IO.interruptible(detailsOf(node)).attempt
        val load = details.flatMap(result => results.offer(Msg.Loaded(node, result.left.map(failure(node)))))
        for
          token <- IO.unique
          // Removes its own entry only. A cancelled load can finish after a newer load of the
          // same node has registered, and must not unregister that one.
          fiber <- supervisor.supervise(load.guarantee(inFlight.update(forget(node, token))))
          _ <- inFlight.update(_.updated(node, token -> fiber))
        yield ()

      case Cmd.Cancel(node) =>
        // The cancel itself runs in the background: it waits for the load to stop, and the loop
        // must not wait with it.
        inFlight
          .modify(running => (running - node, running.get(node)))
          .flatMap(_.traverse_((_, fiber) => supervisor.supervise(fiber.cancel)))

    private def forget(node: Node, token: Unique.Token)(
        running: Map[Node, (Unique.Token, Fiber[IO, Throwable, Unit])]
    ) =
      if running.get(node).exists(_._1 == token) then running - node else running

    private def detailsOf(node: Node): List[String] = node match
      case Node.Table(name) => Iceberg.describe(catalog, TableIdentifier.parse(name)).lines
      case Node.Snapshots(table) => Iceberg.snapshots(catalog, TableIdentifier.parse(table)).lines
      case Node.Refs(table) => Iceberg.refs(catalog, TableIdentifier.parse(table)).lines
      case Node.Warehouse | Node.Namespace(_) => Nil // listed, never loaded as details

    /** The failure as the equivalent CLI command would report it — same words, same advice. */
    private def failure(node: Node)(error: Throwable): List[String] =
      val invocation = node match
        case Node.Warehouse => Invocation.Ls(ref, None, 0)
        case Node.Namespace(name) => Invocation.Ls(ref, Some(name), 0)
        case Node.Table(name) => Invocation.Describe(ref, name)
        case Node.Snapshots(table) => Invocation.Snapshots(ref, table, 0)
        case Node.Refs(table) => Invocation.Refs(ref, table, 0)
      Failure.from(error, invocation).lines

  private def namespaceOf(node: Node): Namespace = node match
    case Node.Namespace(name) => Main.parseNamespace(name)
    case _ => Namespace.empty
