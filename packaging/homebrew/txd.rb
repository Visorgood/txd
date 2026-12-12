# Copyright 2026 Viacheslav Inozemtsev
# SPDX-License-Identifier: Apache-2.0

# The Homebrew formula for txd. The release workflow (.github/workflows/release.yml) fills in the
# version and the archive's checksum and writes it to Formula/txd.rb in Visorgood/homebrew-tap:
# edit it here, not there.
class Txd < Formula
  desc "Explore and diagnose Apache Iceberg tables in the terminal"
  homepage "https://github.com/Visorgood/txd"
  url "https://github.com/Visorgood/txd/releases/download/v@VERSION@/txd-@VERSION@.zip"
  sha256 "@SHA256@"
  license "Apache-2.0"

  # 21 and no other: Iceberg and the Hadoop client libraries break on newer JDKs.
  depends_on "openjdk@21"

  def install
    libexec.install "bin", "lib"
    rm libexec/"bin/txd.bat"
    # Not the overridable JAVA_HOME: one set for a newer JDK would be the one the tool ran on.
    (bin/"txd").write_env_script libexec/"bin/txd", Language::Java.java_home_env("21")
  end

  test do
    assert_match "txd #{version}", shell_output("#{bin}/txd --version")
    # A catalog of the catalogs file, listed: the launcher on Java 21, the file, and Iceberg's
    # Hadoop catalog, all at once. An empty warehouse lists nothing, and that is a success.
    (testpath/"warehouse").mkpath
    (testpath/"catalogs.yaml").write "catalogs:\n  local:\n    warehouse: #{testpath}/warehouse\n"
    with_env(TXD_CONFIG: (testpath/"catalogs.yaml").to_s) do
      system bin/"txd", "ls"
    end
  end
end
