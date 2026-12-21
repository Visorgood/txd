// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.iceberg

import io.github.visorgood.txd.*
import org.apache.iceberg.{BaseTable, StaticTableOperations}

import java.nio.charset.StandardCharsets.UTF_8
import scala.util.{Try, Using}

/** An Iceberg table with no catalog: found by its directory, or by one of its metadata files
  * (R13).
  *
  * A catalog's one job for a reader is to say which metadata file is the table now. Without
  * one, the files say it themselves: a Hadoop table's `version-hint.text` names its version;
  * otherwise the metadata file with the highest number is the newest. A commit that failed can
  * leave a numbered file no catalog ever pointed at, so naming a metadata file opens exactly that
  * version, whatever is newer.
  *
  * Opened with `StaticTableOperations`, which reads one metadata file and refuses every commit:
  * the table is read-only by construction.
  */
object IcebergPath:

  /** `v3.metadata.json`, `v3.gz.metadata.json`, `00003-<uuid>.metadata.json` → 3. */
  private val Numbered = """^v?(\d+)[-.]""".r

  /** Whether `location` is an Iceberg metadata file that is there, or a table's directory whose
    * `metadata/` holds one. Listed, not opened, so that a store refusing the keys says so.
    */
  def detect(storage: Storage, location: String): Boolean =
    if PathConnector.isMetadataFile(location) then storage.list(location).hasNext
    else metadataFiles(storage, location).hasNext

  /** Which metadata file is the table now: the one named, the one the version hint names, or
    * the newest by number, then by time.
    */
  def current(storage: Storage, location: String): String =
    if PathConnector.isMetadataFile(location) then location
    else
      val root = location.stripSuffix("/")
      hinted(storage, root).getOrElse(
        metadataFiles(storage, root)
          .flatMap(file =>
            version(file.path).map(number => (number, file.modified.fold(0L)(_.toEpochMilli), file.path))
          )
          .maxByOption((number, modified, _) => (number, modified))
          .map(_._3)
          .getOrElse(throw FailureException(Failure.Corrupt(root, "no Iceberg metadata file under metadata/")))
      )

  /** The table at a located reference, as a catalog would have loaded it. Opened at a metadata
    * file it names, it is that version, and knows whether its directory holds a newer one.
    */
  def load(ref: LocatedTableRef, session: Session): IcebergTableRef =
    val storage = session.storage(ref.location, ref.properties)
    val file = current(storage, ref.location)
    val newer =
      if !PathConnector.isMetadataFile(ref.location) then None
      else
        val at = file.lastIndexOf("/metadata/")
        Option
          .when(at > 0)(file.take(at))
          .flatMap(root => Try(current(storage, root)).toOption)
          .filter(newest => version(newest).zip(version(file)).exists(_ > _))
    val operations = PinnedOperations(file, StorageFileIO(storage), newer)
    IcebergTableRef(ref.name, BaseTable(operations, ref.name.toString))

  /** A table read at one metadata file, and the newest of its directory when that is another:
    * what is said of the table at the version opened has to say that it is not the table now.
    */
  final class PinnedOperations(location: String, files: org.apache.iceberg.io.FileIO, val newer: Option[String])
      extends StaticTableOperations(location, files)

  def version(path: String): Option[Long] =
    Numbered.findFirstMatchIn(path.substring(path.lastIndexOf('/') + 1)).flatMap(_.group(1).toLongOption)

  private def metadataFiles(storage: Storage, root: String): Iterator[FileInfo] =
    storage.list(s"${root.stripSuffix("/")}/metadata/").filter(file => PathConnector.isMetadataFile(file.path))

  /** What `version-hint.text` names, when there is one and the file it names is there – or the
    * versions after it, as long as each is there: the hint is written after the commit, so it
    * can be behind, and Iceberg's own Hadoop tables look past it the same way.
    */
  private def hinted(storage: Storage, root: String): Option[String] =
    def file(number: Int) =
      List(s"v$number.metadata.json", s"v$number.gz.metadata.json")
        .map(name => s"$root/metadata/$name")
        .find(path => Try(storage.length(path)).isSuccess)
    Try(
      Using.resource(storage.open(s"$root/metadata/version-hint.text"))(in => String(in.readAllBytes, UTF_8))
    ).toOption
      .flatMap(_.trim.toIntOption)
      .flatMap(number =>
        file(number).map(found =>
          Iterator
            .iterate(number + 1)(_ + 1)
            .map(file)
            .takeWhile(_.isDefined)
            .flatten
            .foldLeft(found)((_, next) => next)
        )
      )
