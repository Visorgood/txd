// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.app

import io.github.visorgood.txd.{CatalogRef, Failure}
import io.github.visorgood.txd.iceberg.Lake

import java.nio.file.{Files, Path}
import scala.jdk.CollectionConverters.*
import scala.util.Using

class DemoSuite extends munit.FunSuite:

  private val temp = FunFixture[Path](_ => Files.createTempDirectory("txd-demo"), _ => ())

  // A small demo: two commits, a spec change between them, and every file real.
  private val Small = 120

  temp.test("the demo is made in a directory that is missing or empty, then kept as it is") { root =>
    val dir = root.resolve("demo")
    assert(Demo.ensure(dir, Small).exists(_.isInstanceOf[Demo.Found.Made]))
    assert(Files.exists(dir.resolve(Demo.Marker)))
    def snapshots = Using.resource(Lake.open(dir))(_.loadTable(Lake.id).snapshots.asScala.size)
    val made = snapshots
    assertEquals(Demo.ensure(dir, Small), Right(Demo.Found.Kept))
    assertEquals(snapshots, made)
    val empty = Files.createDirectories(root.resolve("empty"))
    assert(Demo.ensure(empty, Small).exists(_.isInstanceOf[Demo.Found.Made]))
  }

  temp.test("a directory that holds anything else is left alone: it may be someone's, or a demo not finished") { root =>
    Files.writeString(root.resolve("notes.txt"), "mine")
    val refused = Demo.ensure(root, Small)
    assert(refused.left.exists(_.contains("remove it, or give another directory with --at")), refused.toString)
    assertEquals(Using.resource(Files.list(root))(_.iterator.asScala.toList), List(root.resolve("notes.txt")))
  }

  test("the demo is kept under the cache directory, as the catalogs file is under the config one") {
    assertEquals(Demo.location(Map("XDG_CACHE_HOME" -> "/c")), Path.of("/c/txd/demo"))
    assertEquals(Demo.location(Map("HOME" -> "/home/me")), Path.of("/home/me/.cache/txd/demo"))
  }

  temp.test("-c demo is the demo once it is made, and the catalogs file's own demo comes first") { root =>
    val env =
      Map("XDG_CACHE_HOME" -> root.resolve("cache").toString, "XDG_CONFIG_HOME" -> root.resolve("config").toString)
    val dir = Demo.location(env)
    def demo(overrides: Map[String, String] = Map.empty) = Main.resolve(Target.Named(Some("demo"), overrides), env)
    assertEquals(
      demo(),
      Left(
        Failure.Misconfigured(
          "catalog 'demo'",
          List(s"the demo is not made yet: txd demo makes it, in ${dir.toString}")
        )
      )
    )
    assert(Demo.ensure(dir, Small).isRight)
    assertEquals(demo(), Right(CatalogRef.at(dir.toString, None)))
    assertEquals(demo(Map("k" -> "v")).map(_.properties.get("k")), Right(Some("v")))
    val file = Files.createDirectories(root.resolve("config/txd")).resolve("catalogs.yaml")
    Files.writeString(file, "catalogs:\n  demo:\n    warehouse: /elsewhere\n")
    assertEquals(demo(), Right(CatalogRef(Map("warehouse" -> "/elsewhere"), Some("demo"))))
  }
