// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.app

import io.github.visorgood.txd.*
import io.github.visorgood.txd.app.S3Server.all
import io.github.visorgood.txd.iceberg.*
import io.github.visorgood.txd.iceberg.RestCatalog.Guard
import io.github.visorgood.txd.parquet.Parquet
import org.apache.iceberg.catalog.{Namespace, TableIdentifier}
import org.apache.iceberg.inmemory.InMemoryCatalog

import java.util.UUID
import scala.jdk.CollectionConverters.*
import scala.util.Using

/** Files and footers of a table whose files are in S3, behind a REST catalog that vends keys.
  *
  * The whole path is real except its two ends: the client is Iceberg's `RESTCatalog` with
  * `S3FileIO` and the AWS SDK, talking HTTP to [[RestCatalog]] for metadata and to [[S3Server]]
  * for files. The table is `staging.pageviews` from [[Warehouse]], written by Iceberg into an
  * `InMemoryCatalog` under an `s3://` location – which is where the S3 server reads it from.
  */
class StorageSuite extends munit.FunSuite:

  private val keys = S3Server.Keys("vended-key", "vended-secret", "vended-session-token")
  private val id = TableIdentifier.of(Namespace.of("staging"), "pageviews")

  /** A catalog vending `vended` in front of a store accepting `accepted`, both up for `body`. */
  private def withStorage[A](vended: S3Server.Keys, accepted: S3Server.Keys = keys)(
      body: (RestCatalog, S3Server) => A
  ): A =
    served(accepted, Guard.Open)((s3, _) => RestCatalog.Storage.Vended(vended.vendedFor(s3)))(body)

  /** A catalog asking for `guard` and telling clients about storage as `storage` says, given the
    * store and the bucket, in front of a store accepting `accepted`.
    */
  private def served[A](accepted: S3Server.Keys, guard: Guard)(storage: (S3Server, String) => RestCatalog.Storage)(
      body: (RestCatalog, S3Server) => A
  ): A =
    val s3 = S3Server.start(accepted)
    // Its own bucket per test: InMemoryFileIO keeps one map for the whole JVM.
    val bucket = s"lake-${UUID.randomUUID.toString.take(8)}"
    val backend = InMemoryCatalog()
    backend.initialize("memory", Map("warehouse" -> s"s3://$bucket").asJava)
    backend.createNamespace(id.namespace)
    val _ = Warehouse.createPageviews(backend, id)
    val rest = RestCatalog.serve(backend, "demo", storage(s3, bucket), guard)
    try body(rest, s3)
    finally
      rest.close()
      s3.close()

  test("a REST catalog is asked to vend credentials, with every table it loads") {
    assertEquals(
      RestAccess.VendedCredentials.properties,
      Map(RestConnector.AccessDelegation -> "vended-credentials")
    )
    withStorage(keys) { (rest, _) =>
      Using.resource(Iceberg.open(rest.ref)) { catalog =>
        val _ = Read.describe(catalog, id)
        val _ = Read.describe(catalog, id)
      }
      assertEquals(rest.delegations.asScala.toList, List("vended-credentials", "vended-credentials"))
    }
  }

  test("with the keys the catalog vends, a table's files and a file's footer are read from S3") {
    withStorage(keys) { (rest, s3) =>
      Using.resource(Iceberg.open(rest.ref)) { catalog =>
        val files = Gathered.of(catalog, id)
        assertEquals(files.index.partitions.size, 3)
        assert(files.files.forall(_.path.startsWith("s3://lake-")), files.files.map(_.path))
        val late = files.files.find(_.name == "us-late.parquet").get
        val footer = Parquet.footer(FileIOStorage(catalog.loadTable(id).io), late.path)
        assertEquals(footer.rowCount, 300L)
        assertEquals(footer.rowGroups.map(_.rowCount).sum, 300L)
      }
      val requests = s3.requests.all
      assert(requests.exists(_.method == "HEAD"), requests)
      assert(requests.exists(_.range.isDefined), "the footer is read as a range, not the whole file")
      assertEquals(requests.flatMap(_.accessKeyId).distinct, List("vended-key"))
      assertEquals(requests.flatMap(_.sessionToken).distinct, List("vended-session-token"))
    }
  }

  test("keys the store refuses fail as access denied by storage, in the store's own words") {
    val stale = S3Server.Keys("expired-key", "expired-secret", "expired-token")
    withStorage(vended = stale, accepted = keys) { (rest, _) =>
      Using.resource(Iceberg.open(rest.ref)) { catalog =>
        val error = intercept[Exception](Read.partitions(catalog.loadTable(id)))
        Main.failure(error, Invocation.Describe(rest.ref, Some(TableName.parse(id.toString)))) match
          case Failure.AccessDenied("storage", detail) => assert(detail.contains("403"), detail)
          case other => fail(s"expected access denied by storage, got ${other.toString}")
      }
    }
  }

  test("keys that have expired are renewed at the route the catalog names, authenticated as the catalog is") {
    // Lakekeeper since 0.11: the keys as a storage credential, with when they expire and where to
    // renew them. These expired a minute ago, and the store takes only the renewed ones.
    val stale = S3Server.Keys("expired-key", "expired-secret", "expired-token")
    val now = System.currentTimeMillis
    served(accepted = keys, guard = Guard.Bearer("t0ken")) { (s3, bucket) =>
      RestCatalog.Storage.Renewable(
        config = s3.reach,
        prefix = s"s3://$bucket",
        vended = stale.credential(expiresAt = now - 60_000),
        renewed = keys.credential(expiresAt = now + 3_600_000)
      )
    } { (rest, s3) =>
      Using.resource(RestConnector.client(rest.ref.updated("token", "t0ken"))) { catalog =>
        assertEquals(Gathered.of(catalog, id).index.partitions.size, 3)
      }
      assertEquals(s3.requests.all.flatMap(_.accessKeyId).distinct, List("vended-key"))
      val renewals = rest.requests.asScala.toList.filter(_.path.endsWith("/credentials"))
      assert(renewals.nonEmpty, rest.requests.asScala.toList)
      assertEquals(renewals.flatMap(_.authorization).distinct, List("Bearer t0ken"))
    }
  }

  test("a range header names inclusive offsets, clipped to the object, from either end") {
    assertEquals(S3Server.rangeOf("bytes=0-9", 100), Some(0L -> 9L))
    assertEquals(S3Server.rangeOf("bytes=90-", 100), Some(90L -> 99L))
    assertEquals(S3Server.rangeOf("bytes=-8", 100), Some(92L -> 99L))
    assertEquals(S3Server.rangeOf("bytes=95-200", 100), Some(95L -> 99L))
  }
