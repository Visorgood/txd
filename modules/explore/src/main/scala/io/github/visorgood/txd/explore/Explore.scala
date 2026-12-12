// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.explore

import cats.effect.std.{Queue, Supervisor}
import cats.effect.{Fiber, IO, Ref, Unique}
import cats.syntax.all.*
import fs2.Stream
import io.github.visorgood.txd.{Node, Source}

import scala.concurrent.duration.*

/** What `explore` needs from a terminal: input to read, and somewhere to draw.
  *
  * A trait so the loop can be driven by a scripted screen in tests; the TUI in `app` is the real one.
  */
trait Screen:
  /** Keys and resizes, as they happen. */
  def messages: Stream[IO, Msg]
  def draw(state: Explorer): IO[Unit]

/** Runs `explore`: the loop that folds messages through [[Explorer.update]], and the loads.
  *
  * The loop in one line: `messages → update → (state, cmds) → run cmds, draw state`. Results of
  * the loads come back as messages on the same stream, so the state is only ever changed by
  * `update`, on one fiber, one message at a time – no locks, and no state shared with a load.
  */
object Explore:

  /** Polls for input this often, so stopping the loop never waits long on a blocked read. */
  val PollMs = 100

  /** How long a load that may be cancelled waits before it reads. Holding ↓ through a thousand
    * partitions starts a load on each and cancels it on the next; one cancelled while it waits
    * has read nothing. Short enough not to be seen on the one the selection stops at.
    */
  val Settle: FiniteDuration = 120.millis

  def loop(root: Node, screen: Screen): IO[Explorer] =
    // Every load runs under the supervisor, so leaving `explore` cancels whatever is still in
    // flight instead of letting it outlive the catalog it reads from.
    Supervisor[IO](await = false).use { supervisor =>
      for
        results <- Queue.unbounded[IO, Msg]
        inFlight <- Ref.of[IO, Map[Source[?], (Unique.Token, Fiber[IO, Throwable, Unit])]](Map.empty)
        loader = Loader(results, supervisor, inFlight)
        (initial, cmds) = Explorer.start(root)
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
      * local files at once. A socket read inside an HTTP client may ignore the interrupt and
      * finish; its answer is then dropped by the cancelled fiber, never shown.
      */
    private def load[A](source: Source[A]): IO[Unit] =
      val settled = if source.cancellable then IO.sleep(Settle) else IO.unit
      // Timed from the fetch, not the settling: what it cost decides how long it is kept.
      val answer = settled *> abandonable(IO.interruptible(source.fetch())).attempt.timed
      val offer = answer.flatMap((took, result) =>
        results.offer(Msg.Loaded(source, result.left.map(source.failure), took.toMillis))
      )
      for
        token <- IO.unique
        // The load waits until it is registered: one that finished first would unregister
        // nothing, then be registered for good.
        registered <- IO.deferred[Unit]
        // Removes its own entry only. A cancelled load can finish after a newer load of the
        // same source has registered, and must not unregister that one.
        fiber <- supervisor.supervise((registered.get *> offer).guarantee(inFlight.update(forget(source, token))))
        _ <- inFlight.update(_.updated(source, token -> fiber)) *> registered.complete(())
      yield ()

    /** `io` on a fiber of its own, whose cancellation is started, not awaited.
      *
      * Cancelling `IO.interruptible` interrupts the thread and then waits for the call to
      * return, and a socket read may not notice the interrupt. Leaving `explore` cancels every
      * load still running, so quitting during such a read would wait – the terminal still in raw
      * mode – until the socket gave up. Here the thread is interrupted all the same, and whatever
      * the read answers later is dropped; closing the catalog, which comes next, ends it.
      */
    private def abandonable[A](io: IO[A]): IO[A] =
      IO.uncancelable { poll =>
        io.start.flatMap(fiber => poll(fiber.joinWithNever).onCancel(fiber.cancel.start.void))
      }

    private def forget(source: Source[?], token: Unique.Token)(
        running: Map[Source[?], (Unique.Token, Fiber[IO, Throwable, Unit])]
    ) =
      if running.get(source).exists(_._1 == token) then running - source else running
