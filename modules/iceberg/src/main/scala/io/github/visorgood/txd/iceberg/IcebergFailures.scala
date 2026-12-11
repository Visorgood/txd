// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.iceberg

import io.github.visorgood.txd.{Failure, FailureContext, FailureTranslation}
import org.apache.iceberg.exceptions.{
  ForbiddenException,
  NoSuchNamespaceException,
  NoSuchTableException,
  NoSuchWarehouseException,
  NotAuthorizedException,
  NotFoundException
}

import scala.util.control.NoStackTrace

/** Raised before Iceberg is asked anything, so the real problem can be named.
  *
  * A missing warehouse otherwise surfaces as `NoSuchNamespaceException` with an empty namespace,
  * which tells the user nothing. `NoStackTrace` because this is control flow, not a defect: the
  * trace is never printed and filling it in is the expensive part of throwing.
  */
final class WarehouseMissing(val path: String) extends RuntimeException(path) with NoStackTrace

/** What Iceberg throws, in the user's terms. */
object IcebergFailures extends FailureTranslation:
  def recognise(context: FailureContext): PartialFunction[Throwable, Failure] =
    case _: WarehouseMissing => Failure.WarehouseNotFound(context.catalog)
    case _: NoSuchWarehouseException => Failure.WarehouseNotFound(context.catalog)
    case _: NoSuchTableException => Failure.TableNotFound(context.subject, context.catalog)
    case _: NoSuchNamespaceException => Failure.NamespaceNotFound(context.subject, context.catalog)
    // The REST client's names for 401 and 403: no credentials or bad ones, and credentials that
    // do not reach this warehouse or table.
    case failed: NotAuthorizedException => Failure.AccessDenied(context.catalog.location, Failure.describe(failed))
    case failed: ForbiddenException => Failure.AccessDenied(context.catalog.location, Failure.describe(failed))
    // A file the metadata names but storage does not have: HadoopFileIO's FileNotFoundException
    // and S3FileIO's NoSuchKey, both wrapped in this.
    case failed: NotFoundException => Failure.FileMissing(Failure.describe(failed))
