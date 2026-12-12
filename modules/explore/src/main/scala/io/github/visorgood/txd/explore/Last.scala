// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.explore

import java.util.concurrent.atomic.AtomicReference

/** The last few answers of a pure function, most recently asked first.
  *
  * Memoization for drawing: a frame asks for the same panel, and the same laid-out tab, as the
  * frame before it until a key or a load changes it, and going back to a node asks for one it
  * asked for a moment ago. `same` says when two keys are the same question – by identity, for a
  * value too big to compare.
  *
  * Shared by whichever thread asks, so the entries are swapped whole: two threads asking at once
  * may both compute, and neither sees half of the other's answer.
  */
final class Last[K, V](size: Int)(same: (K, K) => Boolean):
  private val entries = AtomicReference[List[(K, V)]](Nil)

  def apply(key: K)(compute: => V): V =
    val answer = entries.get.collectFirst { case (asked, kept) if same(asked, key) => kept }.getOrElse(compute)
    val _ = entries.updateAndGet(kept => ((key -> answer) :: kept.filterNot((asked, _) => same(asked, key))).take(size))
    answer
