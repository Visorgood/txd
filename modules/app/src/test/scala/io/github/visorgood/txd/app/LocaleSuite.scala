// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.app

import java.nio.file.{Files, Path}
import java.util.Locale
import scala.jdk.CollectionConverters.*
import scala.util.Using

/** Nothing the tool prints or matches on follows the machine's locale.
  *
  * The JDK's case conversion does: under Turkish, `"PUFFIN".toLowerCase` is `puffın`, with a
  * dotless i, and a deletion vector's format is then one this build has no reader for. Labels
  * change too – `nulls_fırst`, `optıonal`. Every conversion names `Locale.ROOT`; this reads the
  * sources for one that does not, since a test running under Turkish would change the locale of
  * every suite running beside it.
  */
class LocaleSuite extends munit.FunSuite:

  private val bare = """\.to(Lower|Upper)Case\b(?!\(Locale\.ROOT\))""".r

  private def root: Path =
    Iterator
      .iterate(Path.of(sys.props("user.dir")).toAbsolutePath)(_.getParent)
      .takeWhile(_ != null)
      .find(dir => Files.exists(dir.resolve("build.sbt")) && Files.isDirectory(dir.resolve("modules")))
      .getOrElse(fail("no build.sbt above the working directory"))

  test("the Turkish dotless i is why: the default locale changes what a format's name is") {
    assertEquals("PUFFIN".toLowerCase(Locale.forLanguageTag("tr-TR")), "puffın")
    assertEquals("PUFFIN".toLowerCase(Locale.ROOT), "puffin")
  }

  test("every case conversion in the tool's sources names Locale.ROOT") {
    val sources = Using.resource(Files.walk(root.resolve("modules")))(
      _.iterator.asScala.filter(path => path.toString.endsWith(".scala") && path.toString.contains("/src/main/")).toList
    )
    assert(sources.size > 20, sources)
    val bareOnes = for
      source <- sources
      (line, number) <- Files.readAllLines(source).asScala.zipWithIndex
      if bare.findFirstIn(line).isDefined
    yield s"${root.relativize(source).toString}:${(number + 1).toString}: ${line.trim}"
    assertEquals(bareOnes, Nil)
  }
