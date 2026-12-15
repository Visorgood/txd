// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.app

import io.github.visorgood.txd.LocalStorage
import io.github.visorgood.txd.orc.{Orc, Written}
import org.apache.orc.CompressionKind

import java.nio.file.{Files, Path}
import java.util.Comparator

/** ORC's codecs, on the classpath the app ships rather than the orc module's own.
  *
  * The tail and the row index are compressed with the file's codec, so reading them exercises it.
  * orc-core is built against aircompressor 0.27, and the app's other libraries bring a newer one,
  * which wins: this is the check that the one the app ships still decompresses every codec.
  */
class OrcCodecsSuite extends munit.FunSuite:

  private var dir: Path = scala.compiletime.uninitialized

  override def beforeAll(): Unit = dir = Files.createTempDirectory("txd-orc-codecs")
  override def afterAll(): Unit = Files.walk(dir).sorted(Comparator.reverseOrder()).forEach(Files.delete)

  CompressionKind.values.toList.foreach { kind =>
    test(s"a file compressed with ${kind.toString} reads its tail and row index") {
      val path = Written.write(dir, kind, s"people-${kind.toString}.orc").toString
      val tail = Orc.tail(LocalStorage, path)
      assertEquals(tail.compression, kind.toString)
      assertEquals(tail.rowCount, Written.Rows.toLong)
      val last = tail.stripes.last
      val footer = Orc.stripe(LocalStorage, path, tail, last.ordinal)
      val index = Orc.rowIndex(LocalStorage, path, tail, last.ordinal, footer.rowIndexOf(1).get)
      assertEquals(index.map(_.rows).sum, last.rowCount)
    }
  }
