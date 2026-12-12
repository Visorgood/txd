# Releasing

A release is a git tag. Pushing `v0.1.0` runs `.github/workflows/release.yml`, which tests the
commit, builds an archive per platform on that platform, publishes them on GitHub Releases, writes
the Homebrew formula into [Visorgood/homebrew-tap](https://github.com/Visorgood/homebrew-tap), and
installs from there on every platform to prove the formula works. Nothing is bumped by hand.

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
with every jar, `jre/`, `LICENSE` and `NOTICE`. `jre/` is a Java 21 runtime of only the modules
the tool uses, made by jlink (sbt-native-packager's `JlinkPlugin`, the list in `build.sbt`) from
the JDK the build runs on, and the launcher prefers it to any `JAVA_HOME` – so nothing has to be
installed first, and no other Java is used: Iceberg and the Hadoop client libraries break on
newer JDKs (AGENTS.md). A runtime is native code, so the release builds four archives, each on a
runner of its platform: `txd-<version>-macos-arm64.zip`, `-macos-x64`, `-linux-x64` and
`-linux-arm64`. The runtime's own licences are under `jre/legal/`.

The formula is `packaging/homebrew/txd.rb`, kept next to the code it installs. The workflow fills
in the version and each archive's checksum and commits it to the tap as `Formula/txd.rb`; edits go
here, never there. It depends on nothing – it installs the archive for the machine's platform – so
nothing is built, and it installs where Homebrew no longer builds bottles, such as macOS 14 and
Intel Macs. Its test runs `txd --version` and lists an empty warehouse through a catalogs file:
the launcher, the bundled runtime, the file and Iceberg's Hadoop catalog in one step. The workflow
installs it on the newest macOS, the oldest one GitHub still runs (15), an Intel Mac and Linux,
and on each checks that the Java it ran on is the archive's.

**Size.** An archive is about 150 MB: 115 MB of jars and 40 MB of runtime. The AWS SDK's Netty
client is left out (4.3 MB): S3FileIO reads with the synchronous one. The largest part is Hadoop's
client, 48 MB, which `HadoopCatalog` and parquet-hadoop's reader need; dropping it means a
warehouse catalog of the tool's own over `LocalStorage`, and Parquet footers read without Hadoop's
classes – a change of its own, later.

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

- **Before "Publish the release"** – the tests, an archive: nothing was published. Fix, then move
  the tag: `git tag -d v0.1.0 && git push origin :refs/tags/v0.1.0`, tag again, push.
- **At the formula** – the release exists, the tap does not have it: fix the token, then re-run
  the failed jobs from the workflow run's page.
- **At an install** – the formula is in the tap and broken on that platform: fix
  `packaging/homebrew/txd.rb`, or the runtime's modules in `build.sbt`, and release the next patch
  version. A published version is never replaced.

## Later

A `.deb` attached to each release; GraalVM native-image only as an experiment. And homebrew-core,
so that `brew install txd` needs no tap – once the project is notable enough for its policy.
