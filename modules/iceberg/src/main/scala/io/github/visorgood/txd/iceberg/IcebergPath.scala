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

  /** The table at a located reference, as a catalog would have loaded it. */
  def load(ref: LocatedTableRef, session: Session): IcebergTableRef =
    val storage = session.storage(ref.location, ref.properties)
    val operations = StaticTableOperations(current(storage, ref.location), StorageFileIO(storage))
    IcebergTableRef(ref.name, BaseTable(operations, ref.name.toString))

  def version(path: String): Option[Long] =
    Numbered.findFirstMatchIn(path.substring(path.lastIndexOf('/') + 1)).flatMap(_.group(1).toLongOption)

  private def metadataFiles(storage: Storage, root: String): Iterator[FileInfo] =
    storage.list(s"${root.stripSuffix("/")}/metadata/").filter(file => PathConnector.isMetadataFile(file.path))

  /** What `version-hint.text` names, when there is one and the file it names is there. */
  private def hinted(storage: Storage, root: String): Option[String] =
    Try(
      Using.resource(storage.open(s"$root/metadata/version-hint.text"))(in => String(in.readAllBytes, UTF_8))
    ).toOption
      .flatMap(_.trim.toIntOption)
      .flatMap(number =>
        List(s"v$number.metadata.json", s"v$number.gz.metadata.json")
          .map(name => s"$root/metadata/$name")
          .find(path => Try(storage.length(path)).isSuccess)
      )
