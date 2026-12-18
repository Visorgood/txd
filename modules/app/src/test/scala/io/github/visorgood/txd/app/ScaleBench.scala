// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.app

import io.github.visorgood.txd.*
import io.github.visorgood.txd.explore.*
import io.github.visorgood.txd.iceberg.*

import scala.util.Using

/** What exploring a big table costs: each read the tree makes on the way down, and a frame.
  *
  * Not a test: numbers to compare, printed. Run against a table [[BigTable]] built:
  * {{{
  * sbt "iceberg/Test/runMain io.github.visorgood.txd.iceberg.BigTable /tmp/big 1000000 5000 1000"
  * sbt "app/Test/runMain io.github.visorgood.txd.app.ScaleBench /tmp/big/big/events"
  * }}}
  * Memory is the heap in use after a collection, before and after a read: what the read keeps.
  */
object ScaleBench:

  def main(args: Array[String]): Unit =
    val location = args.headOption.getOrElse(sys.error("usage: ScaleBench <table location>"))
    val _ = Using.resource(Modules.registry.connect(CatalogRef.at(location))) { catalog =>
      val session = Session(catalog, Modules.registry)
      val table = session.open(Main.named(session, None)).asInstanceOf[IcebergTable]
      println(s"$location, heap up to ${Runtime.getRuntime.maxMemory >> 20} MiB")

      val index = measured("partitions: one planning pass, summed")(Read.partitions(table.loaded))
      println(
        f"  ${index.partitions.size}%,d partitions, ${index.total.dataFiles}%,d data files, " +
          f"${index.total.deleteFiles}%,d delete files, ${index.deletesOf.size}%,d data files with deletes"
      )
      val health = measured("health: metadata, the manifest list, expire_snapshots applied")(
        IcebergSource.Health(table).fetch()
      )
      val withHealth = Loads.empty
        .updated(IcebergSource.Partitions(table), Loadable.Loaded(index))
        .updated(IcebergSource.Health(table), Loadable.Loaded(health))
      val tabs = timed("  its tabs, built")(IcebergNode.Health(table).tabs(withHealth))
      println(f"  ${tabs.map(_.height).sum}%,d lines in ${tabs.size}%,d tabs")
      val biggest = index.partitions.maxBy(_.dataFiles)
      val files = measured(s"one partition's files: ${biggest.label}")(
        Read.partitionFiles(table.loaded, biggest.key)
      )
      val first = files.files.head
      println(f"  ${files.files.size}%,d files, from ${files.files.flatMap(_.manifest).distinct.size}%,d manifests")
      val last = files.files.filter(_.manifest == first.manifest).last
      val _ = measured("one file's metrics, the first its manifest lists for the partition")(
        Read.fileMetrics(table.loaded, first.manifest.get, biggest.key, first.path)
      )
      val _ = measured("one file's metrics, the last")(
        Read.fileMetrics(table.loaded, last.manifest.get, biggest.key, last.path)
      )
      val entries = measured("its manifest's entries, the Manifests node's panel")(
        Read.manifestEntries(table.loaded, first.manifest.get)
      )
      println(f"  ${entries.size}%,d entries")

      val root = table.root
      val partitions = IcebergNode.Partitions(table)
      val partition = IcebergNode.Partition(table, biggest.key)
      val loads = Loads.empty
        .updated(IcebergSource.Partitions(table), Loadable.Loaded(index))
        .updated(IcebergSource.Partition(table, biggest.key), Loadable.Loaded(files))
      val open = Set[Node](root, partitions, partition)
      val onPartitions = Explorer(root, loads, open, partitions, None, 0, running = true)
      val onPartition = onPartitions.copy(selected = partition)
      val onFile = onPartitions.copy(selected = IcebergNode.ContentFile(table, biggest.key, first.path))
      println(f"  ${onPartitions.rows.size}%,d rows in the tree with both open")

      frames("frames on partitions", onPartitions, onPartitions.copy(scroll = 10))
      frames("frames on the biggest partition", onPartition, onPartition.copy(scroll = 10))
      frames("frames on one of its files", onFile, onFile.copy(scroll = 1))

      // Below the file, when it is there to read: its footer, a row group, a column chunk's pages.
      val fileNode = onFile.selected
      if scala.util.Try(table.storage.length(first.path)).isSuccess then
        val counted = Counting(table.storage)
        val footer = measured("the footer alone")(io.github.visorgood.txd.parquet.Parquet.footer(counted, first.path))
        println(
          f"  ${footer.rowGroups.size}%,d row groups, ${footer.columns.size}%,d columns, footer ${footer.footerLength >> 10}%,d KiB; " +
            f"read ${counted.read.get >> 10}%,d KiB of ${footer.fileSize >> 20}%,d MiB in ${counted.opened.get}%,d streams"
        )
        val withFile = measured("the file's metrics, footer and what its format reads first")(read(fileNode, loads))
        val opened = onFile.copy(loads = withFile, expanded = open + fileNode, tab = Some("Row groups"))
        val groups = fileNode.children(withFile)
        println(f"  ${groups.size}%,d row groups")
        frames("frames on its row groups", opened, opened.copy(scroll = 20))
        val lastGroup = groups.last
        val inGroup = opened.copy(expanded = opened.expanded + lastGroup, selected = lastGroup)
        fastest("↓ inside an open row group, and its frame") {
          val (moved, _) = Explorer.update(inGroup, Msg.Pressed(Key.Down))
          Tui.snapshot(moved, 160, 50)
        }
        val chunk = lastGroup.children(withFile).last
        val withPages = measured(s"one column chunk's page index: ${opened.label(chunk)}")(read(chunk, withFile))
        val onChunk =
          opened.copy(loads = withPages, expanded = opened.expanded + lastGroup, selected = chunk, tab = Some("Pages"))
        frames("frames on its pages", onChunk, onChunk.copy(scroll = 1))
      val (moved, _) = Explorer.update(onPartitions, Msg.Pressed(Key.End))
      timed("End: the selection to the last row, and its frame")(Tui.snapshot(moved, 160, 50))
    }

  /** A store that counts what is read through it. */
  private final class Counting(inner: Storage) extends Storage:
    val read = java.util.concurrent.atomic.AtomicLong()
    val opened = java.util.concurrent.atomic.AtomicLong()
    def length(path: String): Long = inner.length(path)
    def list(prefix: String): Iterator[FileInfo] = inner.list(prefix)
    def open(path: String): SeekableInputStream =
      val stream = inner.open(path)
      val _ = opened.incrementAndGet()
      new SeekableInputStream:
        def read(): Int =
          val byte = stream.read()
          if byte >= 0 then Counting.this.read.incrementAndGet(): Unit
          byte
        override def read(bytes: Array[Byte], offset: Int, length: Int): Int =
          val n = stream.read(bytes, offset, length)
          if n > 0 then Counting.this.read.addAndGet(n.toLong): Unit
          n
        override def close(): Unit = stream.close()
        def position: Long = stream.position
        def seek(position: Long): Unit = stream.seek(position)

  /** Every load `node` needs, run one after another until it needs no more, as the CLI does. */
  private def read(node: Node, loads: Loads): Loads =
    node.needs(loads).filterNot(loads.contains) match
      case Nil => loads
      case missing =>
        read(node, missing.foldLeft(loads)((so, source) => so.updated(source, Loadable.Loaded(source.fetch()))))

  /** The first frame of a state, then the fastest of twenty more of it, and of a state that only
    * scrolled: what holding a key costs once the JIT has warmed up.
    */
  private def frames(what: String, state: Explorer, scrolled: Explorer): Unit =
    println(what)
    val _ = timed("  first")(Tui.snapshot(state, 160, 50))
    fastest("  again")(Tui.snapshot(state, 160, 50))
    fastest("  scrolled")(Tui.snapshot(scrolled, 160, 50))

  private def fastest(what: String)(body: => Any): Unit =
    val times = (1 to 20).map { _ =>
      val started = System.nanoTime
      val _ = body
      System.nanoTime - started
    }
    println(f"$what: ${times.min / 1e6}%.1f ms")

  private def timed[A](what: String)(body: => A): A =
    val started = System.nanoTime
    val result = body
    println(f"$what: ${(System.nanoTime - started) / 1e6}%.1f ms")
    result

  private def measured[A](what: String)(body: => A): A =
    val before = used()
    val started = System.nanoTime
    val result = body
    val ms = (System.nanoTime - started) / 1_000_000
    println(f"$what: $ms%,d ms, +${(used() - before) >> 20}%,d MiB kept")
    result

  private def used(): Long =
    System.gc()
    Thread.sleep(100)
    System.gc()
    val runtime = Runtime.getRuntime
    runtime.totalMemory - runtime.freeMemory
