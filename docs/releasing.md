# Releasing

A release is a git tag. Pushing `v0.1.0` runs `.github/workflows/release.yml`, which tests the
commit, builds the archive, publishes it on GitHub Releases, writes the Homebrew formula into
[Visorgood/homebrew-tap](https://github.com/Visorgood/homebrew-tap), and installs from there on a
Mac to prove the formula works. Nothing is bumped by hand.

```bash
git tag v0.1.0
git push origin v0.1.0
```

Users then install with:

```bash
brew install visorgood/tap/txd
```

Before tagging a release that changes authentication, vended credentials or reading from S3, run
the checks of the AWS test stand, [dev/lakekeeper-aws](../dev/lakekeeper-aws/README.md): CI has
no real STS or identity provider.

## The version

sbt-dynver derives it from git (`project/plugins.sbt`): on a tag `v0.1.0` the build is `0.1.0`;
three commits later it is `0.1.0+3-1a2b3c4d`, and with uncommitted files a date is appended. sbt
writes it into each jar's manifest, and `txd --version` reads it from there. Run from classes –
`sbt run`, some tests – there is no manifest, and the version is `unknown`.

A tag that is not `v` and a version – `vnext`, say – is not one sbt-dynver reads, so the archive
comes out under another name, and the release stops there, before anything is published.

## What is released

`sbt app/Universal/packageBin` builds `txd-<version>.zip`: `bin/txd` (and `bin/txd.bat`), `lib/`
with every jar, `LICENSE` and `NOTICE`. One archive for every platform – the tool is a JVM
application – that needs Java 21 to run: Iceberg and the Hadoop client libraries break on newer
JDKs (AGENTS.md).

The formula is `packaging/homebrew/txd.rb`, kept next to the code it installs. The workflow fills
in the version and the archive's checksum and commits it to the tap as `Formula/txd.rb`; edits go
here, never there. It depends on `openjdk@21` and pins `JAVA_HOME` to it – not overridably, since a
`JAVA_HOME` set for a newer JDK would be the one the tool ran on. Its test runs `txd --version`
and lists an empty warehouse through a catalogs file: the launcher, Java 21, the file and Iceberg's
Hadoop catalog in one step.

**Size.** The archive is about 115 MB. The AWS SDK's Netty client is left out (4.3 MB): S3FileIO
reads with the synchronous one. The largest part is Hadoop's client, 48 MB, which `HadoopCatalog`
and parquet-hadoop's reader need; dropping it means a warehouse catalog of the tool's own over
`LocalStorage`, and Parquet footers read without Hadoop's classes – a change of its own, later.

## Once, before the first release

1. **The tap**: a public repository `Visorgood/homebrew-tap`. Homebrew maps `brew install
   visorgood/tap/txd` to `github.com/Visorgood/homebrew-tap`, file `Formula/txd.rb`. Other tools
   can have formulae there later.
2. **A token the workflow can write to the tap with**: a fine-grained personal access token
   (Settings → Developer settings → Personal access tokens → Fine-grained tokens → Generate new
   token), repository access *Only select repositories* → `homebrew-tap`, permission
   *Contents: Read and write*, and nothing else. Saved in this repository as the Actions secret
   `HOMEBREW_TAP_TOKEN` (Settings → Secrets and variables → Actions). When it expires, releases
   publish but stop at the formula: make a new one, replace the secret.
3. **This repository public**: Homebrew downloads the archive from the release without
   credentials.

## When a release fails

- **Before "Publish the release"** – tests, the archive: nothing was published. Fix, then move
  the tag: `git tag -d v0.1.0 && git push origin :refs/tags/v0.1.0`, tag again, push.
- **At the formula** – the release exists, the tap does not have it: fix the token, then re-run
  the failed jobs from the workflow run's page.
- **At the install on a Mac** – the formula is in the tap and broken: fix
  `packaging/homebrew/txd.rb` and release the next patch version. A published version is never
  replaced.

## Later

Archives with a JDK of their own, built by jlink per platform (sbt-native-packager's
`JlinkPlugin`), so nothing has to be installed first; a `.deb` attached to each release; GraalVM
native-image only as an experiment. And homebrew-core, so that `brew install txd` needs no tap –
once the project is notable enough for its policy.
