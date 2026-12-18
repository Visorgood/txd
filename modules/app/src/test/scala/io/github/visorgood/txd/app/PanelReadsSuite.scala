// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.app

import io.github.visorgood.txd.*
import io.github.visorgood.txd.iceberg.Warehouse

import java.nio.file.Path
import scala.annotation.tailrec
import scala.util.Using

/** Every panel reads only what its node names: the rule the panel memo rests on, checked on
  * every node of the fixture warehouse, from catalog to column chunk – and, with an ORC table
  * added, to a column's row index in a stripe.
  *
  * A panel is kept for what it is drawn from – its node, and how each source in its `needs` and
  * `feeds` stands (AGENTS.md). A node whose tabs read anything else would show a stale panel,
  * and nothing in the types stops it. So: build each node's tabs from every answer the walk has,
  * then from its named sources only, and require the same tabs.
  */
class PanelReadsSuite extends munit.FunSuite:

  private var dir: Path = scala.compiletime.uninitialized

  override def beforeAll(): Unit =
    dir = Warehouse.createTemporary()
    Using.resource(Warehouse.open(dir))(OrcTable.create(_, rows = 5000)): Unit
  override def afterAll(): Unit = Warehouse.deleteRecursively(dir)

  /** Each load a node needs, read here, until it needs nothing more; a failure is an answer too. */
  @tailrec private def read(node: Node, loads: Loads): Loads =
    (node.needs(loads) ++ node.feeds(loads)).filterNot(loads.contains) match
      case Nil => loads
      case missing => read(node, missing.foldLeft(loads)((so, source) => so.updated(source, fetched(source))))

  private def fetched[A](source: Source[A]): Loadable[A] =
    try Loadable.Loaded(source.fetch())
    catch case scala.util.control.NonFatal(error) => Loadable.Failed(source.failure(error))

  private def copied[A](source: Source[A], from: Loads, to: Loads): Loads = from(source).fold(to)(to.updated(source, _))

  /** The tree from `node` down, `width` children of each, with every answer read on the way. */
  private def walk(node: Node, loads: Loads, depth: Int, width: Int): (List[Node], Loads) =
    val here = read(node, loads)
    if depth == 0 then (List(node), here)
    else
      node.children(here).take(width).foldLeft((List(node), here)) { case ((seen, so), child) =>
        val (below, more) = walk(child, so, depth - 1, width)
        (seen ::: below, more)
      }

  test("every node's tabs are the same from its named sources alone as from every answer") {
    Using.resource(Modules.registry.connect(CatalogRef.at(dir.toString))) { catalog =>
      Using.resource(Session(catalog, Modules.registry)) { session =>
        // Seven: a table's health, then its six ways down.
        val (nodes, all) = walk(CatalogRoot(session), Loads.empty, depth = 9, width = 7)
        // Down to every kind of node, from the catalog to Parquet column chunks and ORC columns.
        val kinds = nodes.map(_.getClass.getSimpleName).toSet
        assert(
          Set("TableNode", "Health", "Partition", "ContentFile", "RowGroup", "ColumnChunk", "StatisticsFile", "Refs")
            .subsetOf(kinds),
          kinds
        )
        val orc = nodes.map(_.getClass.getName).filter(_.contains(".orc.")).toSet
        assert(Set("OrcNode$Stripe", "OrcNode$Column").forall(kind => orc.exists(_.endsWith(kind))), orc)
        val reading = nodes.filterNot { node =>
          val named = (node.needs(all) ++ node.feeds(all)).distinct.foldLeft(Loads.empty)((to, s) => copied(s, all, to))
          node.tabs(named) == node.tabs(all)
        }
        assertEquals(reading.map(_.title(all)), Nil)
      }
    }
  }
