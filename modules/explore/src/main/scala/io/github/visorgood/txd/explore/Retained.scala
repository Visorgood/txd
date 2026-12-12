// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.explore

import io.github.visorgood.txd.Source

/** Which answers to keep once nothing on screen reads them.
  *
  * Kept so that going back to a node is free, but only so many: a walk down a partition of a
  * hundred thousand files reads a hundred thousand answers, and the loads would otherwise hold
  * every one. The most recently read are kept, up to a budget; the rest are dropped, and read
  * again if their node is selected again.
  *
  * Two budgets, by what an answer cost to get. A walk through files leaves many cheap answers,
  * and they must not push out a storage listing or a partition index that took a minute. What an
  * answer cost is measured – the loader times each fetch – not declared: nothing in a source
  * says what it costs, and the same source is cheap on a laptop and slow over S3.
  *
  * What a selected or open node reads is never dropped: the panel on screen and every child in
  * the tree come from it.
  */
final case class Retained(
    /** Every source that has answered, least recently read first. */
    order: Vector[Source[?]] = Vector.empty,
    /** Those whose fetch took [[Retained.SlowMs]] or more. */
    slow: Set[Source[?]] = Set.empty
):

  /** A source has answered, in `tookMs`: it is now the most recently read. */
  def answered(source: Source[?], tookMs: Long): Retained =
    Retained(
      order.filterNot(_ == source) :+ source,
      if tookMs >= Retained.SlowMs then slow + source else slow - source
    )

  /** These are no longer answered: dropped to be read again. */
  def removed(sources: Iterable[Source[?]]): Retained =
    val gone = sources.toSet
    if gone.isEmpty then this else Retained(order.filterNot(gone), slow -- gone)

  /** The `wanted` sources are read now. Answers to them become the most recently read, and of
    * the rest the oldest past each budget are dropped: returned, to be removed from the loads.
    */
  def read(wanted: Set[Source[?]]): (Retained, Set[Source[?]]) =
    val (now, before) = order.partition(wanted)
    val (idleSlow, idleCheap) = before.partition(slow)
    val dropped = (idleSlow.dropRight(Retained.SlowBudget) ++ idleCheap.dropRight(Retained.CheapBudget)).toSet
    if dropped.isEmpty && now.isEmpty then (this, dropped)
    else (Retained(before.filterNot(dropped) ++ now, slow -- dropped), dropped)

object Retained:

  /** Cheap answers kept when nothing reads them. A Parquet footer of two thousand columns is a
    * few megabytes once read, so this is tens, not thousands.
    */
  val CheapBudget = 32

  /** Slow answers kept when nothing reads them, apart from the cheap ones. */
  val SlowBudget = 4

  /** A fetch this long or longer makes its answer slow: about the delay a user notices. */
  val SlowMs = 1000L
