addSbtPlugin("com.github.sbt"   % "sbt-native-packager" % "1.13.0")
// The version is the git tag: `v0.1.0` builds 0.1.0, and a build after it says how far after –
// `0.1.0+3-1a2b3c4d`, three commits on – and appends the date when files are uncommitted. Nothing
// to bump by hand, and a release is a tag (AGENTS.md, Releasing).
addSbtPlugin("com.github.sbt"   % "sbt-dynver"          % "5.2.0")
// `sbt dependencyUpdates` audits library dependencies against the repositories. It does not
// cover plugin versions – the sbt 1 `reload plugins` trick does not work under sbt 2, see
// the gotcha in AGENTS.md – so the lines in this file still need a manual check.
addSbtPlugin("com.timushev.sbt" % "sbt-updates"         % "0.7.1")
addSbtPlugin("org.scalameta"    % "sbt-scalafmt"        % "2.6.2")
// Every library the archive carries, with its licence: THIRD-PARTY-LICENSES.md in the archive.
addSbtPlugin("com.github.sbt"   % "sbt-license-report"  % "1.10.0")
