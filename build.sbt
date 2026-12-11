ThisBuild / scalaVersion := "3.10.1"
ThisBuild / organization := "io.github.visorgood"

val icebergVersion = "1.12.0"
val hadoopVersion  = "3.5.0"
val tambouiVersion = "0.7.0"
val awsSdkVersion  = "2.60.4"

lazy val root = (project in file("."))
  .enablePlugins(JavaAppPackaging)
  .settings(
    name := "txd",
    libraryDependencies ++= Seq(
      "org.apache.iceberg" %  "iceberg-core"           % icebergVersion,
      // iceberg-core does not depend on Hadoop; HadoopCatalog needs it at compile time.
      // The shaded client pair is two jars — hadoop-common declares 67 dependencies.
      "org.apache.hadoop"  %  "hadoop-client-api"      % hadoopVersion,
      "org.apache.hadoop"  %  "hadoop-client-runtime"  % hadoopVersion % Runtime,
      // Argument parsing. `decline` (not `decline-effect`) brings only cats-core;
      // cats-laws and discipline-scalatest in its pom are test-scoped.
      "com.monovore"       %% "decline"                % "2.6.2",
      // `explore`: a TUI whose loads run in the background and are cancelled when the user moves
      // on — the cancellation trigger AGENTS.md names for bringing Cats Effect back. fs2 carries
      // the stream of keys, resizes and finished loads that the update loop folds over.
      "org.typelevel"      %% "cats-effect"            % "3.7.1",
      "co.fs2"             %% "fs2-core"               % "3.16.0",
      // TamboUI draws; the loop, the state and the loads are ours. Only the JLine backend: the
      // Panama one is compiled for Java 22 and will not load on the JDK 21 this project pins.
      "dev.tamboui"        %  "tamboui-widgets"        % tambouiVersion,
      "dev.tamboui"        %  "tamboui-tui"            % tambouiVersion, // EventParser, KeyEvent
      "dev.tamboui"        %  "tamboui-jline3-backend" % tambouiVersion,
      // Parquet footers: row groups, column chunks, their statistics. The version Iceberg itself
      // uses, so the reader understands every file Iceberg writes.
      "org.apache.parquet" %  "parquet-hadoop"         % "1.17.1",
      // `s3://` files: S3FileIO, which takes the keys a REST catalog vends with each table.
      // iceberg-aws declares no AWS SDK dependency of its own — the SDK is the caller's choice —
      // so the S3 module is named here rather than the 69 MB iceberg-aws-bundle.
      "org.apache.iceberg" %  "iceberg-aws"            % icebergVersion,
      // The one group id too long for the columns above. KMS and STS although neither is used:
      // `AwsProperties`, which every S3FileIO builds, holds a KMS enum as a static default and
      // turns its (empty) assume-role tags into STS model objects in its constructor.
      "software.amazon.awssdk" % "s3"  % awsSdkVersion,
      "software.amazon.awssdk" % "kms" % awsSdkVersion,
      "software.amazon.awssdk" % "sts" % awsSdkVersion,
      // Silences SLF4J's "no providers were found" banner on every run.
      // Swap for a real backend once the tool has something worth logging.
      "org.slf4j"          %  "slf4j-nop"              % "2.0.20" % Runtime,
      "org.scalameta"      %% "munit"                  % "1.3.6"  % Test,
      "org.typelevel"      %% "munit-cats-effect"      % "2.2.1"  % Test,
      // Real Parquet files for the fixture, written the way Iceberg writes them.
      "org.apache.iceberg" %  "iceberg-data"           % icebergVersion % Test,
      "org.apache.iceberg" %  "iceberg-parquet"        % icebergVersion % Test
    ),
    scalacOptions ++= Seq(
      "-deprecation",
      "-feature",
      "-unchecked",
      // One flag for every -W setting the compiler has: unused, value-discard, safe-init,
      // nonunit-statement, shadow and the rest. Replaces a hand-kept list, and makes a new
      // compiler version contribute its new warnings without an edit here.
      "-Wall"
    )
  )
