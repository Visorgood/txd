// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.iceberg

import io.github.visorgood.txd.{Failure, FailureContext, FailureTranslation}
import org.apache.iceberg.exceptions.{
  BadRequestException,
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
    // The identity provider's answers, before the catalog's: a refused client is the provider's
    // doing, not the catalog's, and Iceberg words both as "Not authorized".
    case failed: (NotAuthorizedException | BadRequestException) if oauthError(failed).exists(Refused) =>
      Failure.AccessDenied(identityProvider(context), Failure.describe(failed))
    case failed: BadRequestException if oauthError(failed).contains("invalid_scope") =>
      Failure.Misconfigured(
        s"catalog ${context.catalog.label}",
        List(
          Failure.describe(failed),
          "set scope to one the identity provider grants: with none set, Iceberg asks for `catalog`"
        )
      )
    // The REST client's names for 401 and 403: no credentials or bad ones, and credentials that
    // do not reach this warehouse or table.
    case failed: NotAuthorizedException => Failure.AccessDenied(context.catalog.location, Failure.describe(failed))
    case failed: ForbiddenException => Failure.AccessDenied(context.catalog.location, Failure.describe(failed))
    // A file the metadata names but storage does not have: HadoopFileIO's FileNotFoundException
    // and S3FileIO's NoSuchKey, both wrapped in this.
    case failed: NotFoundException => Failure.FileMissing(Failure.describe(failed))

  /** What an identity provider says when it will not give the client a token: the client is not
    * known, its secret is wrong, or it may not use this grant.
    */
  private val Refused = Set("invalid_client", "unauthorized_client", "invalid_grant")

  /** The error code an identity provider answered with, when Iceberg's OAuth2 client threw `failed`
    * for one. Its `ErrorHandlers.oauthErrorHandler` words them `Not authorized: <code>: …` for
    * `invalid_client` and `Malformed request: <code>: …` for the rest; nothing else in Iceberg
    * puts one of these codes there.
    */
  private def oauthError(failed: RuntimeException): Option[String] =
    OAuthError.findFirstMatchIn(Option(failed.getMessage).getOrElse("")).map(_.group(1))

  private val OAuthError =
    "^(?:Not authorized|Malformed request): (invalid_client|unauthorized_client|invalid_grant|invalid_scope|invalid_request|unsupported_grant_type): ".r

  /** Where the tokens come from, as the catalog names it. */
  private def identityProvider(context: FailureContext): String =
    context.catalog.get("oauth2-server-uri").getOrElse("the identity provider")
