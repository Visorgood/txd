// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd

import java.nio.ByteBuffer
import java.nio.channels.SeekableByteChannel
import java.nio.file.{Files, Path}
import scala.jdk.CollectionConverters.*
import scala.util.Using

/** The local disk, through `java.nio`: the one store the JDK reads with no library, and so the
  * one `core` provides itself, as it translates the JDK's own exceptions itself.
  *
  * Takes plain paths and `file:` URIs alike. No properties: a local file needs no keys.
  */
object LocalStorage extends StorageProvider, Storage:

  val schemes: Set[String] = Set("file")

  def open(properties: Map[String, String]): Storage = this

  def length(path: String): Long = Files.size(pathOf(path))

  def open(path: String): SeekableInputStream = ChannelInput(Files.newByteChannel(pathOf(path)))

  /** Walked whole, then handed out: a local directory is small, and the walk holds a handle that
    * must be closed. A prefix that is not there lists nothing, as it does on an object store.
    *
    * Without Hadoop's checksums: its local file system writes a `.<name>.crc` beside every file
    * it writes and leaves them out of its own listings, so a table Spark or Iceberg wrote locally
    * lists here as it does there – and a checksum is never taken for an orphan.
    */
  def list(prefix: String): Iterator[FileInfo] =
    val root = pathOf(prefix)
    if !Files.exists(root) then Iterator.empty
    else
      Using
        .resource(Files.walk(root)) { paths =>
          paths.iterator.asScala
            .filter(file => Files.isRegularFile(file) && !LocalStorage.isChecksum(file))
            .map(file => FileInfo(file.toString, Files.size(file), Some(Files.getLastModifiedTime(file).toInstant)))
            .toList
        }
        .iterator

  /** As Hadoop's `ChecksumFileSystem` tells one: a hidden file ending in `.crc`. */
  private def isChecksum(file: Path): Boolean =
    val name = file.getFileName.toString
    name.startsWith(".") && name.endsWith(".crc")

  /** A `file:` location as Hadoop takes it: the scheme dropped, and an empty or `localhost`
    * authority, and the rest as written. Never decoded as a URI: `category=x%3Dy` is the name of
    * the directory PyIceberg made for the value `x=y`, and decoding it names one that is not there.
    */
  private def pathOf(location: String): Path =
    if !location.startsWith("file:") then Path.of(location)
    else
      val rest = location.stripPrefix("file:")
      Path.of(if rest.startsWith("//") then rest.drop(2).dropWhile(_ != '/') else rest)

  private final class ChannelInput(channel: SeekableByteChannel) extends SeekableInputStream:
    def read(): Int =
      val one = ByteBuffer.allocate(1)
      if channel.read(one) <= 0 then -1 else one.get(0) & 0xff
    override def read(bytes: Array[Byte], offset: Int, length: Int): Int =
      if length == 0 then 0 else channel.read(ByteBuffer.wrap(bytes, offset, length))
    override def close(): Unit = channel.close()
    def position: Long = channel.position
    def seek(position: Long): Unit =
      val _ = channel.position(position)
