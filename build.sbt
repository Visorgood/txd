ThisBuild / scalaVersion := "3.10.1"
ThisBuild / organization := "io.github.visorgood"

val icebergVersion = "1.12.0"
val hadoopVersion  = "3.5.0"
val tambouiVersion = "0.7.0"
val awsSdkVersion  = "2.60.4"

// One module per family of third-party dependencies that someone may want to leave out
// (docs/architecture.md, decision 9). Dependencies point one way: core ← implementations ← app,
// and core ← explore ← app; no implementation depends on another axis's implementation, nor on
// explore. `test->test` shares fixtures: the Iceberg warehouse the iceberg module builds is what
// app's integration tests walk.

// The model and the contract every format implements to be shown. No library at all.
lazy val core = (project in file("modules/core"))
  .settings(
    common,
    name := "txd-core"
  )

// `explore` itself: its state, its loop and the layout of a panel. No format depends on it.
lazy val explore = (project in file("modules/explore"))
  .dependsOn(core % "compile->compile;test->test")
  .settings(
    common,
    name := "txd-explore",
    libraryDependencies ++= Seq(
      // A TUI whose loads run in the background and are cancelled when the user moves on – the
      // cancellation trigger AGENTS.md names for bringing Cats Effect back. fs2 carries the
      // stream of keys, resizes and finished loads that the update loop folds over.
      "org.typelevel"      %% "cats-effect"            % "3.7.1",
      "co.fs2"             %% "fs2-core"               % "3.16.0"
    )
  )

lazy val iceberg = (project in file("modules/iceberg"))
  // explore in tests only: they walk the format's tree and read its panels as text.
  .dependsOn(core % "compile->compile;test->test", explore % "test->compile")
  .settings(
    common,
    name := "txd-iceberg",
    libraryDependencies ++= Seq(
      "org.apache.iceberg" %  "iceberg-core"           % icebergVersion,
      // iceberg-core does not depend on Hadoop; HadoopCatalog needs it at compile time.
      // The shaded client pair is two jars – hadoop-common declares 67 dependencies.
      "org.apache.hadoop"  %  "hadoop-client-api"      % hadoopVersion,
      "org.apache.hadoop"  %  "hadoop-client-runtime"  % hadoopVersion % Runtime,
      // Real Parquet files for `txd demo` and the fixture, written the way Iceberg writes them.
      "org.apache.iceberg" %  "iceberg-data"           % icebergVersion,
      "org.apache.iceberg" %  "iceberg-parquet"        % icebergVersion
    )
  )

lazy val parquet = (project in file("modules/parquet"))
  // explore in tests only, as for iceberg.
  .dependsOn(core % "compile->compile;test->test", explore % "test->compile")
  .settings(
    common,
    name := "txd-parquet",
    libraryDependencies ++= Seq(
      // Parquet footers: row groups, column chunks, their statistics. The version Iceberg itself
      // uses, so the reader understands every file Iceberg writes.
      "org.apache.parquet" %  "parquet-hadoop"         % "1.17.1",
      // parquet-hadoop declares Hadoop as provided: its reader names Hadoop classes even when
      // handed a plain InputFile, so they have to be on the classpath.
      "org.apache.hadoop"  %  "hadoop-client-api"      % hadoopVersion,
      "org.apache.hadoop"  %  "hadoop-client-runtime"  % hadoopVersion % Runtime
    )
  )

lazy val orc = (project in file("modules/orc"))
  // explore in tests only, as for parquet.
  .dependsOn(core % "compile->compile;test->test", explore % "test->compile")
  .settings(
    common,
    name := "txd-orc",
    libraryDependencies ++= Seq(
      // ORC's tail, stripes and row index. The version and the build Iceberg itself uses: `nohive`
      // carries the Hive vector classes inside, relocated, instead of depending on hive-storage-api.
      ("org.apache.orc"    %  "orc-core"               % "1.9.9").classifier("nohive"),
      // ORC reads through a Hadoop FileSystem, which orc-core declares as provided.
      "org.apache.hadoop"  %  "hadoop-client-api"      % hadoopVersion,
      "org.apache.hadoop"  %  "hadoop-client-runtime"  % hadoopVersion % Runtime
    )
  )

lazy val hive = (project in file("modules/hive"))
  .dependsOn(core % "compile->compile;test->test")
  .settings(
    common,
    name := "txd-hive",
    libraryDependencies ++= Seq(
      // Hive Metastore's Thrift API, spoken by hand: the few calls txd makes, and nothing of
      // Hive's own client, whose version decides which metastores it can talk to (docs/architecture.md).
      // Without the servlet API, which only Thrift's HTTP server uses.
      ("org.apache.thrift" % "libthrift" % "0.22.0").exclude("jakarta.servlet" % "jakarta.servlet-api"),
      // Tests only: Hive 4.1's own generated Thrift classes, to run a metastore's server side in
      // the JVM, so the calls are checked against Hive's code and not against more of ours.
      // Intransitive: the classes are all a fake server needs, and Hive's tree is a metastore's.
      ("org.apache.hive"   % "hive-standalone-metastore-common" % "4.1.0" % Test).intransitive(),
      ("org.apache.thrift" % "libfb303"                         % "0.9.3" % Test).intransitive()
    )
  )

lazy val aws = (project in file("modules/aws"))
  .dependsOn(core % "compile->compile;test->test")
  .settings(
    common,
    name := "txd-aws",
    libraryDependencies ++= Seq(
      // `s3://` files: S3FileIO, which takes the keys a REST catalog vends with each table.
      // iceberg-aws declares no AWS SDK dependency of its own – the SDK is the caller's choice –
      // so the S3 module is named here rather than the 69 MB iceberg-aws-bundle.
      "org.apache.iceberg" %  "iceberg-aws"            % icebergVersion,
      // The one group id too long for the columns above. KMS and STS although neither is used:
      // `AwsProperties`, which every S3FileIO builds, holds a KMS enum as a static default and
      // turns its (empty) assume-role tags into STS model objects in its constructor.
      // Each without Netty, the SDK's asynchronous HTTP client: 4.3 MB of the distribution.
      // S3FileIO reads with the synchronous one (Apache 5, Iceberg's default); only the analytics
      // accelerator and the CRT client are asynchronous, and neither is in the build. Excluded on
      // the dependency, not the project, so that `app`, which resolves these again, excludes it too.
      ("software.amazon.awssdk" % "s3"  % awsSdkVersion).exclude("software.amazon.awssdk" % "netty-nio-client"),
      ("software.amazon.awssdk" % "kms" % awsSdkVersion).exclude("software.amazon.awssdk" % "netty-nio-client"),
      ("software.amazon.awssdk" % "sts" % awsSdkVersion).exclude("software.amazon.awssdk" % "netty-nio-client"),
      // Read only when a profile names them, by the default chain's profile provider, which loads
      // them by class name: SSO and SSO-OIDC for an IAM Identity Center profile (`aws sso login`),
      // Sign-In for a console one (`aws login`). Without them the chain passes such a profile over
      // and reports no credentials at all.
      ("software.amazon.awssdk" % "sso"     % awsSdkVersion).exclude("software.amazon.awssdk" % "netty-nio-client"),
      ("software.amazon.awssdk" % "ssooidc" % awsSdkVersion).exclude("software.amazon.awssdk" % "netty-nio-client"),
      ("software.amazon.awssdk" % "signin"  % awsSdkVersion).exclude("software.amazon.awssdk" % "netty-nio-client")
    )
  )

// The application: the CLI, the TUI and the composition root that wires the modules together.
// Named `txd` so the launcher keeps its name and its path under target/.
lazy val app = (project in file("modules/app"))
  .enablePlugins(JavaAppPackaging, JlinkPlugin)
  .dependsOn(
    core    % "compile;test->test",
    explore % "compile;test->test",
    iceberg % "compile;test->test",
    parquet % "compile;test->test",
    orc     % "compile;test->test",
    hive    % "compile;test->test",
    aws     % "compile;test->test"
  )
  .settings(
    common,
    name := "txd",
    // Apache 2.0 obliges whoever redistributes the code to pass these on: the archive is a
    // redistribution, so they travel in it, next to bin/ and lib/.
    Universal / mappings ++= Seq("LICENSE", "NOTICE").map { name =>
      fileConverter.value.toVirtualFile(((ThisBuild / baseDirectory).value / name).toPath) -> name
    },
    // And so do the libraries' licences: every jar in lib/ is listed with its licence in
    // THIRD-PARTY-LICENSES.md, written by sbt-license-report from the resolved dependencies; the
    // texts of those that are not Apache 2.0 – whose text is LICENSE – are under licenses/, from
    // packaging/licenses/. The JRE's own are in jre/legal/, put there by jlink.
    licenseConfigurations := Set("compile", "runtime"),
    licenseDepExclusions := { case DepModuleInfo("io.github.visorgood", _, _) => true },
    licenseReportTitle := "THIRD-PARTY-LICENSES",
    licenseReportTypes := Seq(MarkDown),
    Universal / mappings ++= {
      val converter = fileConverter.value
      val report = dumpLicenseReport.value / "THIRD-PARTY-LICENSES.md"
      val texts = ((ThisBuild / baseDirectory).value / "packaging" / "licenses").listFiles.toSeq.sortBy(_.getName)
      (converter.toVirtualFile(report.toPath) -> "THIRD-PARTY-LICENSES.md") +:
        texts.map(text => converter.toVirtualFile(text.toPath) -> s"licenses/${text.getName}")
    },
    // Text out as UTF-8 whatever the locale says. With LANG unset – a container, an ssh session –
    // the JDK writes ASCII, and every frame, arrow and dash on screen is a `?`. In the launcher
    // script, not conf/application.ini, which the Homebrew formula does not install.
    // Java travels with the tool, under jre/, and the launcher prefers it to any other: a runtime
    // of only the modules below, made by jlink from the JDK the build runs on – so an archive is
    // for that JDK's platform, and the release builds one on each. The list is jdeps' over every
    // jar, less jdk.javadoc (Hadoop's doclet, which would bring javac), plus what is only ever
    // loaded by name: jdk.crypto.ec for TLS, jdk.security.auth for Hadoop's login, the charsets,
    // zip file systems, DNS and the management beans. Given here, so jdeps does not run: it cannot
    // read these jars as modules.
    jlinkModules := Seq(
      "java.base", "java.desktop", "java.instrument", "java.management", "java.naming", "java.rmi",
      "java.scripting", "java.security.jgss", "java.security.sasl", "java.sql", "jdk.jfr", "jdk.net",
      "jdk.unsupported", "jdk.crypto.ec", "jdk.security.auth", "jdk.charsets", "jdk.zipfs",
      "jdk.naming.dns", "jdk.management"
    ),
    jlinkOptions ++= Seq("--strip-debug", "--no-header-files", "--no-man-pages", "--compress=zip-6"),
    // Every argument is txd's: the launcher's own options – `-h`, `-v`, `-d`, `-D…`, `-J…`, `-main` –
    // would otherwise be taken from anywhere on the command line, so `txd -h` printed the launcher's
    // help. A `--` first ends its options; JAVA_OPTS still reaches the JVM.
    bashScriptExtraDefines ++= Seq(
      """addJava "-Dstdout.encoding=UTF-8"""",
      """addJava "-Dstderr.encoding=UTF-8"""",
      """set -- -- "$@""""
    ),
    libraryDependencies ++= Seq(
      // Argument parsing. `decline` (not `decline-effect`) brings only cats-core;
      // cats-laws and discipline-scalatest in its pom are test-scoped.
      "com.monovore"       %% "decline"                % "2.6.2",
      // The catalogs file. Read as YAML's node tree, not as Java objects: every value stays the
      // text that was written – `warehouse: 0123` is not the number 123 – and every node knows
      // its line, for the error. YAML 1.2, no dependencies of its own.
      "org.snakeyaml"      %  "snakeyaml-engine"       % "3.2",
      // TamboUI draws; the loop, the state and the loads are ours. Only the JLine backend: the
      // Panama one is compiled for Java 22 and will not load on the JDK 21 this project pins.
      "dev.tamboui"        %  "tamboui-widgets"        % tambouiVersion,
      "dev.tamboui"        %  "tamboui-tui"            % tambouiVersion, // EventParser, KeyEvent
      "dev.tamboui"        %  "tamboui-jline3-backend" % tambouiVersion,
      // Iceberg tables with ORC data files, written the way Iceberg writes them, for the tests that
      // check what the table records against what the files say.
      "org.apache.iceberg" %  "iceberg-orc"            % icebergVersion % Test,
      // Silences SLF4J's "no providers were found" banner on every run.
      // Swap for a real backend once the tool has something worth logging.
      "org.slf4j"          %  "slf4j-nop"              % "2.0.20" % Runtime
    )
  )

lazy val root = (project in file("."))
  .aggregate(core, explore, iceberg, parquet, orc, hive, aws, app)
  .settings(
    name := "txd-build",
    publish / skip := true,
    // `sbt run …` from the root runs the application, as it did before the modules.
    Compile / run := (app / Compile / run).evaluated
  )

/** What every module shares: the compiler flags and the test framework. */
lazy val common = Seq(
  // No API docs: nothing is published as a library, and packaging the archive would otherwise run
  // scaladoc over every module, on every `stage`.
  Compile / packageDoc / publishArtifact := false,
  libraryDependencies ++= Seq(
    "org.scalameta"      %% "munit"                  % "1.3.6"  % Test,
    // Property tests: ScalaCheck generators and `forAll`, as munit suites.
    "org.scalameta"      %% "munit-scalacheck"       % "1.3.1"  % Test,
    "org.typelevel"      %% "munit-cats-effect"      % "2.2.1"  % Test
  ),
  scalacOptions ++= Seq(
    "-deprecation",
    "-feature",
    "-unchecked",
    // One flag for every -W setting the compiler has: unused, value-discard, safe-init,
    // nonunit-statement, shadow and the rest. Replaces a hand-kept list, and makes a new
    // compiler version contribute its new warnings without an edit here.
    "-Wall",
    // E235, "Catching everything can lead to unexpected behavior", fires on the last case of
    // every enum that lists several on one line (`case Tree, Panel`): a false positive in 3.10.
    // A real `catch case _: Throwable` still warns, with a message of its own.
    "-Wconf:msg=Catching everything:s",
    // Every warning fails the build. sbt 2 caches a compilation that succeeded, warnings and all,
    // and does not print them again: a warning that does not fail it is seen once, then never.
    "-Werror"
  )
)
