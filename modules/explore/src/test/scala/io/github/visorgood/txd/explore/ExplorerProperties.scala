// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.explore

import io.github.visorgood.txd.*
import munit.ScalaCheckSuite
import org.scalacheck.{Gen, Prop}
import org.scalacheck.Prop.forAll

/** The explorer as a state machine: random walks over `Toy`, keys and answers interleaved, with
  * what must hold after every step. And the pure pieces under it, over every input.
  *
  * Where `ExplorerSuite` says what each key does, this says what no sequence of them may break.
  */
class ExplorerProperties extends ScalaCheckSuite:

  override def scalaCheckTestParameters = super.scalaCheckTestParameters.withMinSuccessfulTests(200)

  // -- a walk -------------------------------------------------------------------

  private val entries: Map[Namespace, List[CatalogEntry]] = Map(
    Namespace.root -> List(CatalogEntry.NamespaceEntry(Namespace.parse("prod"))),
    Namespace.parse("prod") -> List(
      CatalogEntry.TableEntry(TableName.parse("prod.clicks")),
      CatalogEntry.TableEntry(TableName.parse("prod.views"))
    )
  )
  private val session = Session(Toy.Connection(entries), Toy.registry)

  /** What each kind of source answers, when it does: the toy catalog's own data. */
  private def answer[A](source: Source[A]): Either[Failure, A] = source match
    case listing: Listing => Right(entries.getOrElse(listing.namespace, Nil))
    case opened: Opened => Right(Toy.Table(opened.table, session))
    case _: Toy.Summary => Right("a toy")
    case _: Toy.Files => Right(List("a.blk" -> "blocks", "b.blk" -> "blocks", "c.puffin" -> "puffin"))
    case _: Toy.Log => Right(List("one", "two"))
    case _: Toy.Index => Right(List(10L, 20L, 30L))
    case other => Left(Failure.Unexpected("source", other.toString))

  /** One step: a key, or the answer to the n-th load in flight – or its failure. */
  private enum Step:
    case Press(key: Key)
    case Answer(n: Int, fails: Boolean)

  private val keys = List(
    Key.Up,
    Key.Down,
    Key.Left,
    Key.Right,
    Key.Home,
    Key.End,
    Key.PageUp,
    Key.PageDown,
    Key.Enter,
    Key.NextTab,
    Key.Char('r'),
    Key.Char('['),
    Key.Char(']')
  )
  // Right and Down weighed up, so a walk gets down to blocks inside files, five levels deep.
  private val key: Gen[Key] = Gen.frequency(4 -> Gen.const(Key.Right), 3 -> Gen.const(Key.Down), 3 -> Gen.oneOf(keys))
  private val step: Gen[Step] = Gen.frequency(
    5 -> key.map(Step.Press(_)),
    5 -> Gen.zip(Gen.choose(0, 5), Gen.frequency(9 -> false, 1 -> true)).map(Step.Answer(_, _))
  )

  private def deliver[A](source: Source[A], fails: Boolean): Msg =
    Msg.Loaded(source, if fails then Left(Failure.StorageUnreadable("a moment's")) else answer(source))

  /** What must hold of a state the walk reached, `asked` being the loads asked for and not yet
    * answered or cancelled. Empty when all hold; otherwise what does not.
    */
  private def broken(state: Explorer, asked: Set[Source[?]], cmds: List[Cmd]): List[String] =
    val answered = (s: Source[?]) => state.loads(s).exists(_ != Loadable.Loading)
    List(
      Option
        .unless(state.rows.exists(_.node == state.selected))(s"the selection is not a row: ${state.selected.toString}"),
      Option.unless(0 <= state.scroll && state.scroll <= state.maxScroll)(
        s"scroll ${state.scroll.toString} past ${state.maxScroll.toString}"
      ),
      Option.unless(state.loads.inFlight.subsetOf(asked))(
        s"in flight, never asked: ${(state.loads.inFlight -- asked).toString}"
      ),
      Option.unless(cmds.collect { case Cmd.Load(s) => s }.forall(s => state.loads(s).contains(Loadable.Loading)))(
        "a load asked for is not on its way"
      ),
      Option.unless(state.retained.order.forall(answered))("kept as answered, but not answered"),
      Option.unless(state.retained.order.distinct == state.retained.order)("an answer kept twice")
    ).flatten

  property("no walk breaks the explorer: the selection is a row, scroll in range, every load accounted for") {
    forAll(Gen.listOfN(100, step)) { steps =>
      val (start, first) = Explorer.start(CatalogRoot(session))
      val init = (start, first.collect { case Cmd.Load(s) => s }.toSet, List.empty[String])
      val (_, _, problems) = steps.foldLeft(init) { case ((state, asked, problems), next) =>
        if problems.nonEmpty then (state, asked, problems)
        else
          val msg = next match
            case Step.Press(key) => Msg.Pressed(key)
            case Step.Answer(n, fails) =>
              val flying = state.loads.inFlight.toList.sortBy(_.toString)
              if flying.isEmpty then Msg.Redraw else deliver(flying(n % flying.size), fails)
          val (after, cmds) = Explorer.update(state, msg)
          val answeredNow = msg match
            case Msg.Loaded(source, _, _) => Set[Source[?]](source)
            case _ => Set.empty[Source[?]]
          val nowAsked = asked -- answeredNow -- cmds.collect { case Cmd.Cancel(s) => s } ++
            cmds.collect { case Cmd.Load(s) => s }
          (after, nowAsked, broken(after, nowAsked, cmds).map(problem => s"after ${msg.toString}: $problem"))
      }
      Prop(problems.isEmpty) :| problems.mkString("\n")
    }
  }

  test("the walk that found it: a node opened shortens its panel under the scroll, which follows") {
    val steps = List(
      Step.Answer(3, fails = false),
      Step.Press(Key.Down),
      Step.Press(Key.NextTab),
      Step.Answer(2, fails = true),
      Step.Press(Key.Down),
      Step.Press(Key.Char('[')),
      Step.Press(Key.Right)
    )
    val end = steps.foldLeft(Explorer.start(CatalogRoot(session))._1) { (state, next) =>
      val msg = next match
        case Step.Press(key) => Msg.Pressed(key)
        case Step.Answer(n, fails) =>
          val flying = state.loads.inFlight.toList.sortBy(_.toString)
          if flying.isEmpty then Msg.Redraw else deliver(flying(n % flying.size), fails)
      Explorer.update(state, msg)._1
    }
    assert(end.scroll <= end.maxScroll, s"scroll ${end.scroll.toString} past ${end.maxScroll.toString}")
  }

  // -- the pure pieces ---------------------------------------------------------------

  private final case class Numbered(n: Int) extends Source[Int]:
    def fetch(): Int = n
    def failure(error: Throwable): Failure = Failure.Unexpected("numbered", n.toString)

  property("Retained never drops a source that is wanted, keeps both budgets, and keeps each once") {
    val answers = Gen.listOf(Gen.zip(Gen.choose(0, 80), Gen.oneOf(10L, Retained.SlowMs, 5000L)))
    forAll(answers, Gen.listOf(Gen.choose(0, 80))) { (answered, wanted) =>
      val retained = answered.foldLeft(Retained())((kept, a) => kept.answered(Numbered(a._1), a._2))
      val want: Set[Source[?]] = wanted.map(Numbered(_)).toSet
      val (kept, dropped) = retained.read(want)
      val idle = kept.order.filterNot(want)
      dropped.intersect(want).isEmpty &&
      idle.count(kept.slow) <= Retained.SlowBudget &&
      idle.count(source => !kept.slow(source)) <= Retained.CheapBudget &&
      kept.order.distinct == kept.order &&
      (kept.order.toSet ++ dropped) == retained.order.toSet
    }
  }

  private val cell: Gen[Cell] = Gen.alphaNumStr.map(text => Cell(text.take(30)))
  private val column: Gen[Column] =
    for
      header <- Gen.alphaStr.map(_.take(10))
      align <- Gen.oneOf(Align.values.toSeq)
      shrink <- Gen.oneOf(Shrink.values.toSeq)
    yield Column(header, align, shrink)
  // A note of a few words, which wraps when the pane is narrow.
  private val words: Gen[String] = Gen.listOf(Gen.alphaStr.map(_.take(9))).map(_.mkString(" "))
  private val section: Gen[Section] = Gen.oneOf(
    for
      title <- Gen.alphaStr.map(_.take(8))
      note <- words
      rows <- Gen.listOf(Gen.zip(Gen.alphaStr.map(_.take(6)), Gen.listOfN(2, cell)))
    yield Section.Facts(title, note, rows.map((label, value) => Fact(label, value))),
    for
      title <- Gen.alphaStr.map(_.take(8))
      note <- words
      columns <- Gen.choose(1, 4).flatMap(Gen.listOfN(_, column))
      rows <- Gen.listOf(Gen.listOfN(columns.size, cell))
    yield Section.Grid(title, note, columns, rows),
    Gen.listOf(Gen.listOfN(2, cell)).map(Section.Text(_)),
    Gen
      .listOf(Gen.zip(Gen.listOfN(1, cell), Gen.listOf(Gen.alphaStr.map(word => Cell(word.take(12))))))
      .map(lines => Section.Prose(lines.map(Wrapped(_, _))))
  )

  property("a tab laid out at any width has the tab's height at that width, line for line") {
    forAll(Gen.listOf(section).map(Tab("t", _)), Gen.choose(1, 200))((tab, width) =>
      View.layout(tab, width).height == tab.height(width)
    )
  }

  property("blocks put one after another find every line in its block") {
    val block = Gen.listOf(Gen.alphaStr.map(text => List(Cell(text)))).map(lines => Laid.of(lines.toVector))
    forAll(Gen.listOf(block))(blocks => Laid.concat(blocks).all == blocks.flatMap(_.all).toVector)
  }
