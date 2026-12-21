// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}
import java.util.Comparator

/** The one store `core` provides, and how a session picks a store for a location. */
class LocalStorageSuite extends munit.FunSuite:

  private val dir = FunFixture[Path](
    setup = _ =>
      val root = Files.createTempDirectory("txd-local")
      Files.createDirectories(root.resolve("data/day=1"))
      Files.writeString(root.resolve("data/day=1/a.parquet"), "0123456789")
      Files.writeString(root.resolve("data/b.parquet"), "01234")
      root
    ,
    teardown = root => Files.walk(root).sorted(Comparator.reverseOrder()).forEach(Files.delete)
  )

  test("a location's scheme, with a plain path counted as a file") {
    assertEquals(Storage.scheme("s3://bucket/wh/t"), "s3")
    assertEquals(Storage.scheme("abfss://c@account.dfs.core.windows.net/t"), "abfss")
    assertEquals(Storage.scheme("/tmp/wh"), "file")
    assertEquals(Storage.scheme("file:/tmp/wh"), "file")
    assertEquals(Storage.scheme("file:///tmp/wh"), "file")
  }

  dir.test("a listing goes to every depth, with sizes and when each file was written") { root =>
    val listed = LocalStorage.list(root.resolve("data").toString).toList
    assertEquals(
      listed.map(file => Path.of(file.path).getFileName.toString -> file.size).toSet,
      Set("a.parquet" -> 10L, "b.parquet" -> 5L)
    )
    assert(listed.forall(_.modified.isDefined), listed)
    assertEquals(LocalStorage.list(root.resolve("nothing-here").toString).toList, Nil)
  }

  dir.test("Hadoop's checksums beside each file are left out, as Hadoop leaves them out") { root =>
    val _ = Files.write(root.resolve("data/.a.parquet.crc"), Array[Byte](1, 2))
    val _ = Files.write(root.resolve("data/a.crc"), Array[Byte](1))
    val listed = LocalStorage.list(root.resolve("data").toString).map(file => Path.of(file.path).getFileName.toString)
    assertEquals(listed.toSet, Set("a.parquet", "b.parquet", "a.crc"))
  }

  dir.test("a file reads from any position, by path or by file: URI") { root =>
    val file = root.resolve("data/day=1/a.parquet")
    for location <- List(file.toString, file.toUri.toString) do
      val stream = LocalStorage.open(location)
      try
        stream.seek(6)
        assertEquals(new String(stream.readAllBytes(), UTF_8), "6789")
        assertEquals(stream.position, 10L)
      finally stream.close()
    assertEquals(LocalStorage.length(file.toString), 10L)
  }

  dir.test("a file: location is taken as written, not decoded: %3D is in the directory's name") { root =>
    // How PyIceberg escapes the partition value x=y, Hive's way, in the path it writes and records.
    val file = root.resolve("escaped/category=x%3Dy/b.parquet")
    Files.createDirectories(file.getParent)
    Files.writeString(file, "0123")
    val path = file.toString
    for location <- List(s"file://$path", s"file:$path", s"file://localhost$path") do
      assertEquals(LocalStorage.length(location), 4L, location)
    val data = root.resolve("escaped").toString
    assertEquals(LocalStorage.list(s"file://$data").map(_.path).toList, List(path))
  }

  private def session(storages: List[StorageProvider]) =
    val catalog = new CatalogConnection:
      def ref: CatalogRef = CatalogRef.at("/tmp/wh")
      def list(namespace: Namespace): List[CatalogEntry] = Nil
      def resolve(table: TableName): TableRef = throw UnsupportedOperationException()
      def close(): Unit = ()
    Session(catalog, Registry(Nil, Nil, Nil, storages, Nil))

  test("a session opens a store by the location's scheme, and says when the build has none") {
    assertEquals(session(List(LocalStorage)).storage("/tmp/wh/t"), LocalStorage)
    val thrown = intercept[FailureException](session(List(LocalStorage)).storage("gs://bucket/t"))
    assertEquals(thrown.failure, Failure.Unsupported("storage for", "gs://", List("file")))
  }

  test("a store is opened with the catalog's properties, and the table's on top") {
    var received = Map.empty[String, String]
    val recording = new StorageProvider:
      val schemes = Set("s3")
      def open(properties: Map[String, String]): Storage =
        received = properties
        LocalStorage
    val _ =
      session(List(recording)).storage("s3://bucket/t", Map("s3.session-token" -> "vended", "warehouse" -> "table's"))
    assertEquals(received, Map("warehouse" -> "table's", "s3.session-token" -> "vended"))
  }
