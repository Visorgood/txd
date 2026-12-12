// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.iceberg

import java.util.concurrent.{Callable, ExecutionException, ExecutorService}
import scala.jdk.CollectionConverters.*

/** Reads fanned out over a pool of threads: Iceberg's own, unless a table says otherwise.
  *
  * Plain Java concurrency, in a module with no effect library: each read is a blocking Java call,
  * and an `invokeAll` that is interrupted cancels every task still running — which is how a load
  * moved away from stops. Never called from inside a task: a fixed pool whose tasks wait on tasks
  * of their own runs out of threads.
  */
private[iceberg] object WorkerPool:

  /** `f` over every item in `pool`, the results in the items' order; one item runs here. */
  def traverse[A, B](pool: ExecutorService)(items: Vector[A])(f: A => B): Vector[B] =
    if items.size < 2 then items.map(f)
    else
      val tasks = items.map(item => (() => f(item)): Callable[B])
      pool.invokeAll(tasks.asJava).asScala.toVector.map { future =>
        try future.get
        catch case failed: ExecutionException => throw Option(failed.getCause).getOrElse(failed)
      }
