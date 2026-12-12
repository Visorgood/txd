// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd

import java.io.{FileNotFoundException, IOException, UncheckedIOException}
import java.net.{ConnectException, SocketTimeoutException, UnknownHostException}
import java.nio.file.NoSuchFileException
import scala.util.control.NoStackTrace

/** Something the user has to fix, stated in their terms rather than a library's.
  *
  * Every failure here ends the run, so these are values only at the edge: libraries throw as
  * they do and the translations below turn what they threw into one of these, once. A check that
  * fails without ending the run – which `diagnose` will have – is a different thing and belongs
  * in the answer, not here.
  */
enum Failure:
  case TableNotFound(table: String, catalog: CatalogRef)
  case NamespaceNotFound(namespace: String, catalog: CatalogRef)

  /** A command for one table, pointed at a catalog of many and given no name. */
  case TableNotNamed(catalog: CatalogRef)

  /** A location given as one table, where no table format finds its metadata (R13). */
  case NoTable(location: String, formats: List[String])

  /** One case for both kinds: a directory that is not there, and a name the catalog rejects.
    * They are the same mistake – the warehouse named does not exist – and only the wording of
    * the advice differs, which is `Render`'s job, not this enum's.
    */
  case WarehouseNotFound(catalog: CatalogRef)
  case CatalogUnreachable(catalog: String, detail: String)

  /** No answer from where the catalog's tokens come from: an address of its own, so the advice
    * points there and not at the catalog.
    */
  case IdentityProviderUnreachable(uri: String, detail: String)

  /** A command given no location, and no catalogs file to find one in: `name` is the catalog
    * `-c` asked for, if any, and `file` where the catalogs file would be.
    */
  case CatalogNotGiven(name: Option[String], file: String)

  /** Credentials refused: by the catalog (HTTP 401 or 403 from its server), or by the store. The
    * most common failure against a hosted catalog, and one whose fix is never in the tool.
    */
  case AccessDenied(by: String, detail: String)
  case StorageUnreadable(detail: String)

  /** A file the table's metadata names and storage does not have. Not a problem of access: the
    * file was deleted outside the table format, or the table was copied without its data.
    */
  case FileMissing(detail: String)

  /** A configuration the tool cannot use, with everything wrong in it at once: the catalogs file,
    * or a catalog's properties checked before it is connected to. `source` says where – a file, a
    * catalog – so the fix can be found.
    */
  case Misconfigured(source: String, problems: List[String])

  /** Something this build has no implementation for: a table format, a catalog type, a scheme. */
  case Unsupported(what: String, name: String, supported: List[String])

  /** A command asking a table for what its format does not have: the snapshots of a format with
    * no snapshots. Each format names its own parts (docs/architecture.md, decision 8), so this is
    * the format's answer, not a gap in the build.
    */
  case NotInFormat(what: String, format: String, table: String, catalog: CatalogRef)

  /** A file or a piece of metadata that is not what it claims to be: truncated, or not that format. */
  case Corrupt(subject: String, detail: String)
  case Unexpected(kind: String, detail: String)

/** A failure already stated in the user's terms, thrown where it is first known.
  *
  * For the tool's own checks – a format missing from this build, a file whose magic bytes are
  * wrong – which have no library exception to translate. `Failure.from` takes it as it is.
  * `NoStackTrace` because this is control flow, not a defect.
  */
final class FailureException(val failure: Failure) extends RuntimeException(failure.toString) with NoStackTrace

/** What a failure is reported against: the name the user asked for, in the catalog they named. */
final case class FailureContext(subject: String, catalog: CatalogRef)

/** One module's knowledge of what its library throws.
  *
  * The Chain of Responsibility: each module adds a translation for its own library's exceptions
  * – Iceberg's, the AWS SDK's – and the registry tries them in order. The core knows only the
  * JDK's ([[JvmFailures]]), because the core depends on no other library.
  */
trait FailureTranslation:
  def recognise(context: FailureContext): PartialFunction[Throwable, Failure]

object Failure:

  /** Classifies whatever was thrown with the first translation that recognises it.
    *
    * The whole cause chain is searched, outermost first, not just the outermost throwable: Hadoop,
    * HTTP clients and thread pools all wrap, and a wrapped "no such table" is still a missing table.
    */
  def from(error: Throwable, context: FailureContext, translations: List[FailureTranslation]): Failure =
    val recognised =
      translations.map(_.recognise(context)).foldLeft(PartialFunction.empty[Throwable, Failure])(_ orElse _)
    val stated: PartialFunction[Throwable, Failure] = { case raised: FailureException => raised.failure }
    chain(error)
      .collectFirst(stated orElse recognised)
      .getOrElse(Unexpected(error.getClass.getSimpleName, describe(error)))

  /** An exception and everything it wraps, outermost first.
    *
    * Lazy and bounded because a cause chain is allowed to be cyclic; nothing sane is this deep.
    */
  private def chain(error: Throwable): LazyList[Throwable] =
    LazyList
      .unfold(Option(error))(_.map(current => (current, Option(current.getCause))))
      .take(16)

  /** `getMessage` is a nullable Java getter, so it needs lifting before it can be trusted. */
  private[txd] def describe(error: Throwable): String =
    Option(error.getMessage).filter(_.nonEmpty).getOrElse(error.getClass.getName)

  /** The namespace a table lives in – where `ls` should be pointed to find the right name. */
  private[txd] def parentOf(table: String): String =
    table.split('.').dropRight(1).mkString(".")

/** The JDK's own exceptions: a catalog that never answered, and storage that could not be read. */
object JvmFailures extends FailureTranslation:
  def recognise(context: FailureContext): PartialFunction[Throwable, Failure] =
    // Before the IOException cases below, which these extend. A catalog that never answered
    // is not unreadable storage: with REST, no storage was touched at all.
    case failed: ConnectException => Failure.CatalogUnreachable(context.catalog.location, Failure.describe(failed))
    case failed: UnknownHostException => Failure.CatalogUnreachable(context.catalog.location, Failure.describe(failed))
    case failed: SocketTimeoutException =>
      Failure.CatalogUnreachable(context.catalog.location, Failure.describe(failed))
    // A missing file is not unreadable storage. The unchecked wrapper is looked into because it
    // is the outer exception, and the chain is classified outermost first.
    case failed: FileNotFoundException => Failure.FileMissing(Failure.describe(failed))
    case failed: NoSuchFileException => Failure.FileMissing(Failure.describe(failed))
    case failed: UncheckedIOException if missing(failed.getCause) => Failure.FileMissing(Failure.describe(failed))
    case failed: UncheckedIOException => Failure.StorageUnreadable(Failure.describe(failed))
    case failed: IOException => Failure.StorageUnreadable(Failure.describe(failed))

  private def missing(cause: Throwable | Null): Boolean = cause match
    case _: FileNotFoundException | _: NoSuchFileException => true
    case _ => false
