// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.iceberg

import io.github.visorgood.txd.{Failure, FailureException, Storage}
import org.apache.iceberg.puffin.Puffin

import java.nio.charset.StandardCharsets
import java.nio.{ByteBuffer, ByteOrder}
import scala.jdk.CollectionConverters.*
import scala.util.Using

/** A Puffin file's footer, read through the tool's [[Storage]] with iceberg-core's own reader. */
object PuffinReads:

  /** The last twelve bytes are read first and checked, as Parquet's are: a file that is not Puffin
    * is reported as such, not as whatever the JSON parser would make of its tail.
    */
  def footer(storage: Storage, path: String, size: Option[Long]): PuffinFooter =
    val length = size.getOrElse(storage.length(path))
    val last = if length < 20 then Array.emptyByteArray else lastBytes(storage, path, length)
    val (footerSize, compressed) =
      tail(last, length).fold(detail => throw FailureException(Failure.Corrupt(path, detail)), identity)
    Using.resource(
      Puffin.read(StorageInputFile(storage, path, Some(length))).withFileSize(length).withFooterSize(footerSize).build()
    ) { reader =>
      val metadata = reader.fileMetadata
      PuffinFooter(
        fileSize = length,
        footerSize = footerSize,
        footerCompressed = compressed,
        properties = metadata.properties.asScala.toMap,
        blobs = metadata.blobs.asScala.toVector.zipWithIndex.map { (blob, i) =>
          PuffinBlob(
            ordinal = i,
            kind = blob.`type`,
            fields = blob.inputFields.asScala.toList.map(_.intValue),
            snapshotId = blob.snapshotId,
            sequenceNumber = blob.sequenceNumber,
            offset = blob.offset,
            length = blob.length,
            compression = Option(blob.compressionCodec),
            properties = blob.properties.asScala.toMap
          )
        }
      )
    }

  /** The footer's size and whether its payload is compressed, from a file's last twelve bytes:
    * the payload's size (four bytes, little-endian), the flags (four bytes, the first bit of the
    * first being "compressed"), the magic `PFA1`. The footer is the payload with a magic before
    * it and those twelve bytes after. Pure: what is wrong with them, or what they say.
    */
  private[iceberg] def tail(last: Array[Byte], length: Long): Either[String, (Long, Boolean)] =
    if length < 20 then Left(s"${length.toString} bytes: too short for a Puffin file")
    else if last.length < 12 then Left(s"shorter than ${length.toString} bytes")
    else
      val magic = new String(last, 8, 4, StandardCharsets.US_ASCII)
      if magic != "PFA1" then
        Left(s"not a Puffin file: it ends in ${magic.map(c => if c.isControl then '.' else c)}, not PFA1")
      else
        val payload = ByteBuffer.wrap(last, 0, 4).order(ByteOrder.LITTLE_ENDIAN).getInt & 0xffffffffL
        Right((payload + 16, (last(4) & 1) != 0))

  private def lastBytes(storage: Storage, path: String, length: Long): Array[Byte] =
    Using.resource(storage.open(path)) { stream =>
      stream.seek(length - 12)
      stream.readNBytes(12)
    }
