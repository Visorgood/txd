// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.app

import io.github.visorgood.txd.{CatalogRef, Failure}
import io.github.visorgood.txd.iceberg.Lake

import java.nio.file.{Files, Path}
import scala.jdk.CollectionConverters.*
import scala.util.Using

/** `txd demo`: a warehouse to try the tool on without a catalog of one's own – made once, on this
  * machine, then opened like any other.
  *
  * It holds one table, `lake.pageviews`: three months of a table of web events, every file real –
  * a spec changed halfway, a column added, position and equality deletes, a compaction, tags,
  * statistics, orphan files – so every node of the tree, its health, and a file down to a page
  * have something to show. Made here rather than downloaded: an Iceberg table names its files by
  * absolute paths, so one made elsewhere would name files this machine does not have.
  */
object Demo:

  /** Data files written: a few seconds on a laptop, about 40 MB. */
  val DataFiles: Int = 3000

  /** What says a directory holds a demo this command made, all of it. Written last, so a run
    * stopped half-way leaves a directory without it, which is not opened as a demo.
    */
  val Marker = ".txd-demo"

  /** Where the demo is kept: `txd/demo` under `XDG_CACHE_HOME`, else under `~/.cache` – the
    * catalogs file's rule, for a cache.
    */
  def location(env: Map[String, String]): Path =
    val cache = env.get("XDG_CACHE_HOME").filter(_.nonEmpty).map(Path.of(_)).getOrElse {
      Path.of(env.getOrElse("HOME", System.getProperty("user.home"))).resolve(".cache")
    }
    cache.resolve("txd").resolve("demo")

  /** The name `-c` knows the demo by, when the catalogs file has no catalog of that name: the
    * file's own comes first. A name rather than an entry written into the file – the file is the
    * user's, edited by hand, and an entry would outlive a demo removed from the cache.
    */
  val Name = "demo"

  /** The demo as a catalog, once `txd demo` has made it. */
  def catalog(env: Map[String, String]): Either[Failure, CatalogRef] =
    val dir = location(env)
    Either.cond(
      Files.exists(dir.resolve(Marker)),
      CatalogRef.at(dir.toString, None),
      Failure.Misconfigured(
        s"catalog '$Name'",
        List(s"the demo is not made yet: txd demo makes it, in ${dir.toString}")
      )
    )

  /** What [[ensure]] found. */
  enum Found:
    case Made(seconds: Long)
    case Kept

  /** The demo at `dir`: kept if a run made it before, made if `dir` is missing or empty – told to
    * `making` first, for what takes a while. A directory that holds anything else is left alone:
    * it may be someone's.
    */
  def ensure(dir: Path, files: Int = DataFiles, making: () => Unit = () => ()): Either[String, Found] =
    if Files.exists(dir.resolve(Marker)) then Right(Found.Kept)
    else if Files.exists(dir) && !(Files.isDirectory(dir) && empty(dir)) then
      Left(
        s"${dir.toString} holds something txd did not make, or a demo it did not finish: " +
          "remove it, or give another directory with --at"
      )
    else
      making()
      val started = System.nanoTime
      val _ = Files.createDirectories(dir)
      val _ = Using.resource(Lake.open(dir))(catalog => Lake.create(catalog, files))
      val _ = Files.writeString(dir.resolve(Marker), s"${Main.version}\n")
      Right(Found.Made((System.nanoTime - started) / 1_000_000_000))

  private def empty(dir: Path): Boolean = Using.resource(Files.list(dir))(_.iterator.asScala.isEmpty)
