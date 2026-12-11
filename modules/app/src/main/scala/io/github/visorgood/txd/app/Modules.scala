// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.app

import io.github.visorgood.txd.{JvmFailures, LocalStorage, Registry}
import io.github.visorgood.txd.aws.AwsFailures
import io.github.visorgood.txd.iceberg.{HadoopConnector, IcebergFailures, IcebergFormat, PuffinFormat, RestConnector}
import io.github.visorgood.txd.parquet.ParquetFormat

/** The composition root: every implementation this build includes, on every axis.
  *
  * The only place that names them. Adding a format, a catalog or a store is a module and a
  * line here; nothing that uses the registry changes (docs/architecture.md, decisions 2 and 9).
  */
object Modules:

  val registry: Registry = Registry(
    connectors = List(HadoopConnector, RestConnector()),
    tableFormats = List(IcebergFormat),
    fileFormats = List(ParquetFormat, PuffinFormat),
    // For a format with no I/O of its own. Iceberg brings its FileIO, which covers s3:// too.
    storages = List(LocalStorage),
    // In order: the libraries' own exceptions before the JDK's, which they often wrap or extend.
    failures = List(IcebergFailures, AwsFailures, JvmFailures)
  )
