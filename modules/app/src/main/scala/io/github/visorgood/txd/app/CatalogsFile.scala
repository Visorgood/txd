// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.app

import cats.data.{Validated, ValidatedNel}
import cats.syntax.all.*
import io.github.visorgood.txd.{CatalogRef, Failure}
import org.snakeyaml.engine.v2.api.LoadSettings
import org.snakeyaml.engine.v2.api.lowlevel.Compose
import org.snakeyaml.engine.v2.exceptions.{MarkedYamlEngineException, YamlEngineException}
import org.snakeyaml.engine.v2.nodes.{MappingNode, Node, NodeTuple, ScalarNode, Tag}

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}
import scala.jdk.CollectionConverters.*
import scala.jdk.OptionConverters.*
import scala.util.Try
import scala.util.matching.Regex

/** The catalogs file: catalogs named once, so a command names them in a word (`-c prod`) and their
  * secrets never pass through the command line.
  *
  * {{{
  * default: lakekeeper
  * catalogs:
  *   lakekeeper:
  *     uri: http://localhost:8181/catalog
  *     warehouse: demo
  *     credential: \${env:LAKEKEEPER_CREDENTIAL}
  *     oauth2-server-uri: http://localhost:30080/realms/iceberg/protocol/openid-connect/token
  *     scope: lakekeeper
  * }}}
  *
  * A catalog is the properties its client takes, under Iceberg's own names – what a Spark or
  * PyIceberg configuration already has, copied rather than translated (docs/architecture.md,
  * decision 4). A value may hold references, `${env:NAME}` and `${file:path}`, which are read
  * only for the catalog a command uses: a variable another catalog needs may be unset.
  *
  * @param catalogs every catalog by name, its values as written, references not yet read
  */
final case class CatalogsFile(path: Path, default: Option[String], catalogs: Map[String, CatalogRef]):

  /** The catalog named, or the default one: the file's `default`, or its only catalog. */
  def catalog(name: Option[String]): Either[Failure, CatalogRef] =
    val only = Option.when(catalogs.size == 1)(catalogs.keys.head)
    name.orElse(default).orElse(only) match
      case Some(chosen) => catalogs.get(chosen).toRight(problem(s"no catalog '$chosen' in it; it has $known"))
      case None => Left(problem(s"no catalog named, and no default: set default, or name one with -c ($known)"))

  private def known: String = catalogs.keys.toList.sorted.mkString(", ")

  private def problem(text: String) = Failure.Misconfigured(path.toString, List(text))

object CatalogsFile:

  val Name = "catalogs.yaml"

  /** Where the file is: `TXD_CONFIG` when set, else `txd/catalogs.yaml` under `XDG_CONFIG_HOME`,
    * else under `~/.config` – on macOS too, as `gh`, `git` and most command-line tools do.
    */
  def location(env: Map[String, String]): Path =
    env.get("TXD_CONFIG").filter(_.nonEmpty).map(Path.of(_)).getOrElse {
      val config = env.get("XDG_CONFIG_HOME").filter(_.nonEmpty).map(Path.of(_)).getOrElse(home(env).resolve(".config"))
      config.resolve("txd").resolve(Name)
    }

  private def home(env: Map[String, String]): Path = Path.of(env.getOrElse("HOME", System.getProperty("user.home")))

  /** The file, if there is one. Its absence is not a failure – a location on the command line needs
    * none – unless `TXD_CONFIG` names it: then it was meant to be there.
    */
  def load(env: Map[String, String]): Either[Failure, Option[CatalogsFile]] =
    val path = location(env)
    if Files.isRegularFile(path) then
      Try(Files.readString(path, UTF_8)).toEither
        .leftMap(error => Failure.Misconfigured(path.toString, List(Failure.describe(error))))
        .flatMap(parse(path, _).toEither.leftMap(problems => Failure.Misconfigured(path.toString, problems.toList)))
        .map(Some(_))
    else if env.get("TXD_CONFIG").exists(_.nonEmpty) then
      Left(Failure.Misconfigured(path.toString, List("TXD_CONFIG names it, and there is no such file")))
    else Right(None)

  // ------------------------------------------------------------------- parsing

  /** The file's text as catalogs, with every problem in it at once.
    *
    * YAML is read as its node tree (`Compose`), not as Java objects: a value stays the text that
    * was written, and each node knows its line. What is accepted on top of plain YAML is little:
    * two keys at the top, and under each catalog any keys at all – a nested map is joined into
    * dotted keys, so `s3: {endpoint: …}` and `s3.endpoint: …` are the same property.
    *
    * `ValidatedNel` rather than `Either` because every problem is independent of the others: a
    * typo in one catalog does not hide a missing value in the next, and the user fixes the file
    * once. `Either` stops at the first; `Validated` accumulates, which is why it has no `flatMap`.
    */
  def parse(path: Path, text: String): ValidatedNel[String, CatalogsFile] =
    compose(path, text).andThen {
      case None => "the file is empty: expected catalogs: and, under it, one catalog or more".invalidNel
      case Some(root: MappingNode) => document(path, root)
      case Some(other) => s"${at(other)}expected a map with catalogs: at the top".invalidNel
    }

  private def compose(path: Path, text: String): ValidatedNel[String, Option[Node]] =
    val settings = LoadSettings.builder().setLabel(path.toString).build()
    Validated
      .catchOnly[YamlEngineException](Compose(settings).composeString(text).toScala)
      .leftMap {
        case marked: MarkedYamlEngineException =>
          val where = marked.getProblemMark.toScala.fold("")(mark => s"line ${mark.getLine + 1}: ")
          s"$where${Option(marked.getProblem).getOrElse(Failure.describe(marked))}"
        case other => Failure.describe(other)
      }
      .toValidatedNel

  private val Default = "default"
  private val Catalogs = "catalogs"

  private def document(path: Path, root: MappingNode): ValidatedNel[String, CatalogsFile] =
    entries(root, "").andThen { top =>
      val unknown = top.collect {
        case (key, keyNode, _) if key != Default && key != Catalogs =>
          s"${at(keyNode)}unknown key '$key': the top has only $Default: and $Catalogs:".invalidNel[Unit]
      }
      val default = top.collectFirst { case (Default, _, node) => scalar(node, Default) }.sequence
      val catalogs = top.collectFirst { case (Catalogs, _, node) => node } match
        case Some(node: MappingNode) => named(node)
        case Some(other) => s"${at(other)}$Catalogs: is to hold catalogs by name".invalidNel
        case None => s"no $Catalogs: in the file".invalidNel
      val once = duplicates(top.map(_._1), "")
      (once, unknown.sequence_, default, catalogs).tupled.andThen { (_, _, default, catalogs) =>
        default.filterNot(catalogs.contains) match
          case Some(missing) => s"$Default: names '$missing', which is not among the catalogs".invalidNel
          case None => CatalogsFile(path, default, catalogs).validNel
      }
    }

  /** Every catalog under `catalogs:`, by name. */
  private def named(node: MappingNode): ValidatedNel[String, Map[String, CatalogRef]] =
    entries(node, s"$Catalogs.").andThen {
      case Nil => s"${at(node)}$Catalogs: is empty: name one catalog at least".invalidNel
      case catalogs =>
        duplicates(catalogs.map(_._1), s"$Catalogs.") *>
          catalogs.traverse((name, _, value) => catalog(name, value)).map(_.toMap)
    }

  private def catalog(name: String, value: Node): ValidatedNel[String, (String, CatalogRef)] =
    value match
      case properties: MappingNode =>
        val where = s"$Catalogs.$name."
        duplicates(keys(properties, ""), where) *>
          flatten(properties, where, "").map(pairs => name -> CatalogRef(pairs.toMap, Some(name)))
      case other => s"${at(other)}$Catalogs.$name: is to hold the catalog's properties".invalidNel

  /** A catalog's properties, nested maps joined into dotted keys. `where` names the place in the
    * file for a message, `prefix` the key so far.
    */
  private def flatten(node: MappingNode, where: String, prefix: String): ValidatedNel[String, List[(String, String)]] =
    def property(key: String, value: Node): ValidatedNel[String, List[(String, String)]] =
      value match
        case nested: MappingNode => flatten(nested, where, s"$prefix$key.")
        case _ => scalar(value, s"$where$prefix$key").map(text => List(s"$prefix$key" -> text))
    entries(node, where + prefix).andThen(_.flatTraverse((key, _, value) => property(key, value)))

  /** Every property's name under `node`, nested maps joined, whatever its value: for the check
    * that none is given twice, which is to be reported beside what is wrong with the values.
    */
  private def keys(node: MappingNode, prefix: String): List[String] =
    node.getValue.asScala.toList.flatMap { tuple =>
      (tuple.getKeyNode, tuple.getValueNode) match
        case (key: ScalarNode, nested: MappingNode) => keys(nested, s"$prefix${key.getValue}.")
        case (key: ScalarNode, _) => List(prefix + key.getValue)
        case _ => Nil
    }

  /** A map's entries in order – each key as text with its node, and the value's node – or what is
    * wrong with them: a key that is not text, or a merge key.
    */
  private def entries(node: MappingNode, where: String): ValidatedNel[String, List[(String, Node, Node)]] =
    def entry(tuple: NodeTuple): ValidatedNel[String, (String, Node, Node)] = tuple.getKeyNode match
      case key: ScalarNode if key.getTag == Tag.MERGE =>
        s"${at(key)}$where<<: merge keys are not supported: write each property out".invalidNel
      case key: ScalarNode => (key.getValue, key, tuple.getValueNode).validNel
      case other => s"${at(other)}${where}a key that is not text".invalidNel
    node.getValue.asScala.toList.traverse(entry)

  /** A key given twice. YAML forbids it; the composer does not check, and a later value would
    * silently win.
    */
  private def duplicates(keys: List[String], where: String): ValidatedNel[String, Unit] =
    keys
      .groupBy(identity)
      .collect { case (key, repeated) if repeated.size > 1 => key }
      .toList
      .sorted
      .traverse_(key => s"$where$key is given more than once".invalidNel[Unit])

  /** One value, as written. An empty value is YAML's null, which no property can be. */
  private def scalar(node: Node, name: String): ValidatedNel[String, String] = node match
    case value: ScalarNode if value.getTag == Tag.NULL && value.isPlain => s"${at(node)}$name has no value".invalidNel
    case value: ScalarNode => value.getValue.validNel
    case other => s"${at(other)}$name is to be a single value, not a list or a map".invalidNel

  /** `line 7: `, for a message; YAML counts lines from zero. */
  private def at(node: Node): String = node.getStartMark.toScala.fold("")(mark => s"line ${mark.getLine + 1}: ")

  // ---------------------------------------------------------------- references

  private val Reference = """\$\{(env|file):([^}]*)\}""".r

  /** `ref` with its references read: `${env:NAME}` from the environment, `${file:path}` from a file,
    * its trailing line break dropped – a key written by `echo` has one. Every reference that
    * cannot be read is reported, and none of their values is: they are secrets.
    */
  def expand(ref: CatalogRef, env: Map[String, String]): Either[Failure, CatalogRef] =
    def property(key: String, value: String): ValidatedNel[String, (String, String)] =
      expand(key, value, env).map(key -> _)
    ref.properties.toList
      .sortBy(_._1)
      .traverse(property)
      .map(pairs => ref.copy(properties = pairs.toMap))
      .toEither
      .leftMap(problems => Failure.Misconfigured(s"catalog ${ref.label}", problems.toList))

  private def expand(key: String, value: String, env: Map[String, String]): ValidatedNel[String, String] =
    def read(reference: Regex.Match): ValidatedNel[String, (Regex.Match, String)] =
      val name = reference.group(2)
      val text = reference.group(1) match
        case "env" => env.get(name).toValidNel(s"$key: environment variable $name is not set")
        case _ => contents(name, env).leftMap(problem => s"$key: $problem").toValidatedNel
      text.map(reference -> _)
    Reference.findAllMatchIn(value).toList.traverse(read).map { resolved =>
      val (end, parts) = resolved.foldLeft((0, Vector.empty[String])) { case ((from, written), (reference, text)) =>
        (reference.end, written :+ value.substring(from, reference.start) :+ text)
      }
      (parts :+ value.substring(end)).mkString
    }

  private def contents(name: String, env: Map[String, String]): Either[String, String] =
    val path = if name.startsWith("~/") then home(env).resolve(name.drop(2)) else Path.of(name)
    Try(Files.readString(path, UTF_8)).toEither
      .leftMap(_ => s"cannot read ${path.toString}")
      .map(_.replaceAll("[\r\n]+$", ""))
