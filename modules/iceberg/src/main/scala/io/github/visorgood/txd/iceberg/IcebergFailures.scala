// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.iceberg

import io.github.visorgood.txd.{Failure, FailureContext, FailureTranslation}

import java.net.{ConnectException, URI, UnknownHostException}
import org.apache.iceberg.exceptions.{
  BadRequestException,
  ForbiddenException,
  NoSuchNamespaceException,
  NoSuchTableException,
  NoSuchWarehouseException,
  NotAuthorizedException,
  NotFoundException
}

import scala.util.Try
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
    // No answer from the identity provider, before the JDK's translation names the catalog for it.
    case failed: (ConnectException | UnknownHostException) if toIdentityProvider(failed, context) =>
      Failure.IdentityProviderUnreachable(identityProvider(context), Failure.describe(failed))
    // The REST client's names for 401 and 403: no credentials or bad ones, and credentials that
    // do not reach this warehouse or table.
    case failed: NotAuthorizedException => Failure.AccessDenied(context.catalog.location, Failure.describe(failed))
    case failed: ForbiddenException => Failure.AccessDenied(context.catalog.location, Failure.describe(failed))
    // A file the metadata names but storage does not have: HadoopFileIO's FileNotFoundException
    // and S3FileIO's NoSuchKey, both wrapped in this.
    // Its message is the FileIO's sentence around the path: the path is what is said.
    case failed: NotFoundException => Failure.FileMissing(missingPath(Failure.describe(failed)))

  /** The path in what a FileIO says of a file it did not find. */
  private[iceberg] def missingPath(message: String): String =
    List(
      "Failed to open input stream for file: ",
      "Failed to open file: ",
      "Failed to read file: ",
      "File does not exist: ",
      "Location does not exist: ",
      "No in-memory file found for location: "
    ).find(message.startsWith)
      .fold(message)(lead => message.stripPrefix(lead).trim)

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

  /** Whether a connection that failed was to the identity provider. The HTTP client names the host
    * and port it tried; an identity provider on the catalog's own host is told apart only by an
    * explicit port of its own, and otherwise the failure stays the catalog's.
    */
  private def toIdentityProvider(failed: Exception, context: FailureContext): Boolean =
    val tried = Option(failed.getMessage).getOrElse("")
    (context.catalog.get("oauth2-server-uri").flatMap(origin), context.catalog.uri.flatMap(origin)) match
      case (Some((host, port)), Some((catalogHost, catalogPort))) if host == catalogHost =>
        port.exists(own => !catalogPort.contains(own) && tried.contains(s"$host:$own"))
      case (Some((host, port)), _) => tried.contains(host) && port.forall(own => tried.contains(s":$own"))
      case (None, _) => false

  /** A URI's host and its port, if it names one; nothing for text that is not a URI with a host. */
  private def origin(text: String): Option[(String, Option[Int])] =
    Try(URI(text)).toOption.flatMap(uri => Option(uri.getHost).map(_ -> Option.when(uri.getPort >= 0)(uri.getPort)))

  /** Where the tokens come from, as the catalog names it. */
  private def identityProvider(context: FailureContext): String =
    context.catalog.get("oauth2-server-uri").getOrElse("the identity provider")
