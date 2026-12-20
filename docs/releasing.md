# Releasing

A release is a git tag. Nothing is bumped by hand.

```bash
git tag v0.5.0
git push origin v0.5.0
```

`.github/workflows/release.yml` then tests the commit, builds four archives – macOS arm64 and
x64, Linux x64 and arm64, each on its own platform – publishes them on GitHub Releases, writes the
formula into [Visorgood/homebrew-tap](https://github.com/Visorgood/homebrew-tap), and installs
from the tap on each platform to prove it works.

Before a release that changes authentication, vended credentials or S3, run the checks of
[dev/lakekeeper-aws](../dev/lakekeeper-aws/README.md): CI has no real STS or identity provider.

## What it is

- **The version** comes from the last `v*` tag (sbt-dynver): `0.5.0` on the tag,
  `0.5.0+3-1a2b3c4d` three commits later. A tag not of that form stops the release before
  anything is published.
- **An archive** (about 150 MB) holds `bin/txd`, the jars, and `jre/`: a Java 21 runtime of only
  the modules used (jlink, the list in `build.sbt`), which the launcher prefers to any other Java.
- **The formula** is `packaging/homebrew/txd.rb`; the workflow fills in the version and
  checksums. Edit it here, never in the tap.
- **The tap token** is the Actions secret `HOMEBREW_TAP_TOKEN`: a fine-grained token with
  *Contents: Read and write* on `homebrew-tap` only. When it expires, releases stop at the
  formula: make a new one and replace the secret.

## When it fails

- **Before "Publish the release"**: nothing was published. Fix, delete the tag
  (`git tag -d v0.5.0 && git push origin :refs/tags/v0.5.0`), tag again.
- **At the formula**: fix the token, re-run the failed jobs.
- **At an install**: fix the formula or the runtime's modules and release the next patch. A
  published version is never replaced.
