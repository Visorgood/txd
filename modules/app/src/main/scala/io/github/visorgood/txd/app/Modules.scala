// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.app

import io.github.visorgood.txd.{JvmFailures, LocalStorage, PathConnector, Registry, StorageProvider, TableFormat}
import io.github.visorgood.txd.aws.{AwsFailures, S3StorageProvider}
import io.github.visorgood.txd.hive.{HiveConnector, HiveFailures}
import io.github.visorgood.txd.iceberg.{HadoopConnector, IcebergFailures, IcebergFormat, PuffinFormat, RestConnector}
import io.github.visorgood.txd.orc.OrcFormat
import io.github.visorgood.txd.parquet.ParquetFormat

/** The composition root: every implementation this build includes, on every axis.
  *
  * The only place that names them. Adding a format, a catalog or a store is a module and a
  * line here; nothing that uses the registry changes (docs/architecture.md, decisions 2 and 9).
  */
object Modules:

  val tableFormats: List[TableFormat] = List(IcebergFormat)

  // For a table found by path, and a format with no I/O of its own. A table a catalog loaded
  // is read through its format's own – Iceberg's FileIO, holding what the catalog vended.
  val storages: List[StorageProvider] = List(LocalStorage, S3StorageProvider)

  val registry: Registry = Registry(
    // A path first: a directory is one table when a format finds its metadata there, and a
    // warehouse otherwise.
    connectors = List(PathConnector(tableFormats, storages), HadoopConnector, RestConnector, HiveConnector),
    tableFormats = tableFormats,
    fileFormats = List(ParquetFormat, OrcFormat, PuffinFormat),
    storages = storages,
    // In order: the libraries' own exceptions before the JDK's, which they often wrap or extend.
    failures = List(IcebergFailures, AwsFailures, HiveFailures, JvmFailures)
  )
