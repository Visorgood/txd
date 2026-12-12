// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd

/** References, names and the registry: what every connector is written against. */
class CatalogSuite extends munit.FunSuite:

  private object Directories extends CatalogConnector:
    val name = "directories"
    def accepts(ref: CatalogRef): Boolean = ref.uri.isEmpty
    def connect(ref: CatalogRef): CatalogConnection = throw UnsupportedOperationException()

  private object Server extends CatalogConnector:
    val name = "server"
    def accepts(ref: CatalogRef): Boolean = ref.uri.isDefined
    def connect(ref: CatalogRef): CatalogConnection = throw UnsupportedOperationException()

  private val registry = Registry(List(Directories, Server), Nil, Nil, List(LocalStorage), Nil)

  test("a reference suggests itself again with the flags the command line has, and no other property") {
    val ref = CatalogRef(
      CatalogRef.Uri -> "https://catalog.example/api",
      CatalogRef.Warehouse -> "lake",
      CatalogRef.Type -> "rest",
      "token" -> "secret"
    )
    assertEquals(ref.asArguments, "https://catalog.example/api --warehouse lake --type rest")
    assertEquals(CatalogRef.at("/tmp/wh").asArguments, "/tmp/wh")
    assertEquals(ref.label, "lake")
    assertEquals(ref.location, "https://catalog.example/api")
  }

  test("a namespace is levels, so a level may hold a dot") {
    val dotted = Namespace.of("prod", "events.v2")
    assertEquals(dotted.name, "events.v2")
    assertNotEquals(dotted, Namespace.parse("prod.events.v2"))
    assertEquals(Namespace.parse("prod.events").child("clicks"), Namespace.of("prod", "events", "clicks"))
    assertEquals(Namespace.parse(""), Namespace.root)
  }

  test("a table name is its namespace and its own name, typed with dots") {
    assertEquals(TableName.parse("prod.events.clicks"), TableName(Namespace.of("prod", "events"), "clicks"))
    assertEquals(TableName.parse("clicks"), TableName(Namespace.root, "clicks"))
    assertEquals(TableName.parse("prod.").name, "")
    assertEquals(TableName(Namespace.of("prod", "events"), "clicks").toString, "prod.events.clicks")
  }

  test("type names the connector; without one, the first that accepts the reference takes it") {
    assertEquals(registry.connectorFor(CatalogRef.at("/tmp/wh")), Some(Directories))
    assertEquals(registry.connectorFor(CatalogRef.at("http://host/catalog", Some("w"))), Some(Server))
    assertEquals(registry.connectorFor(CatalogRef.at("/tmp/wh").updated(CatalogRef.Type, "server")), Some(Server))
    assertEquals(registry.connectorFor(CatalogRef.at("/tmp/wh").updated(CatalogRef.Type, "glue")), None)
  }

  test("a catalog type this build lacks is a failure in the user's terms, naming what it has") {
    val thrown = intercept[FailureException](registry.connect(CatalogRef(CatalogRef.Type -> "glue")))
    assertEquals(thrown.failure, Failure.Unsupported("catalog type", "glue", List("directories", "server")))
    assertEquals(
      Render.failure.lines(thrown.failure),
      List("error: no catalog type glue in this build", "       this build has: directories, server")
    )
  }

  test("a failure thrown already stated is taken as it is, however deep it is wrapped") {
    val stated = Failure.Corrupt("a.parquet", "not a Parquet file")
    val wrapped = RuntimeException("loading", FailureException(stated))
    assertEquals(Failure.from(wrapped, FailureContext("a", CatalogRef.at("/wh")), List(JvmFailures)), stated)
  }

  test("what a file's table knows is found by field id first, then by the name in the file") {
    val hints = FileHints(
      List(
        ColumnHint(Some(1), None, "id", "long"),
        ColumnHint(None, Some("col-5f3a"), "event_ts", "timestamp")
      )
    )
    assertEquals(hints.column(Some(1), "anything").map(_.name), Some("id"))
    assertEquals(hints.column(None, "col-5f3a").map(_.name), Some("event_ts"))
    assertEquals(hints.column(Some(9), "col-5f3a").map(_.name), Some("event_ts"))
    assertEquals(hints.column(Some(9), "other"), None)
  }

  test("a missing file is missing, whether thrown as it is or wrapped unchecked") {
    val context = FailureContext("db.t", Toy.ref)
    val classify = (error: Throwable) => Failure.from(error, context, List(JvmFailures))
    assert(classify(java.nio.file.NoSuchFileException("/wh/a.parquet")).isInstanceOf[Failure.FileMissing])
    assert(
      classify(java.io.UncheckedIOException("stat", java.io.FileNotFoundException("/wh/a.parquet")))
        .isInstanceOf[Failure.FileMissing]
    )
    assertEquals(classify(java.io.IOException("disk on fire")), Failure.StorageUnreadable("disk on fire"))
  }

  test("a session opens one store per provider and properties, and closes them when it is closed") {
    var opened, closed = 0
    object Counted extends StorageProvider:
      val schemes: Set[String] = Set("mem")
      def open(properties: Map[String, String]): Storage =
        opened += 1
        new Storage:
          def length(path: String): Long = 0
          def open(path: String): SeekableInputStream = throw UnsupportedOperationException()
          def list(prefix: String): Iterator[FileInfo] = Iterator.empty
          override def close(): Unit = closed += 1
    val session = Session(Toy.Connection(Map.empty), Registry(Nil, Nil, Nil, List(Counted), Nil))
    val first = session.storage("mem://a/t1")
    assert(session.storage("mem://b/t2") eq first, "a second table on the same store reads through the same client")
    assert(!(session.storage("mem://a/t1", Map("token" -> "vended")) eq first), "other properties, another client")
    assertEquals((opened, closed), (2, 0))
    session.close()
    assertEquals(closed, 2)
    // A read abandoned on quitting may still ask: it is refused, not handed a client nobody closes.
    val _ = intercept[FailureException](session.storage("mem://a/t3"))
    assertEquals((opened, closed), (2, 2))
  }
