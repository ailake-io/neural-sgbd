class Nsdb < Formula
  desc "SGBD nativo para neurodados e BCI — motor HTAP multi-modal em Rust (tipo DuckDB)"
  homepage "https://github.com/ailake-io/neural-sgbd"
  version "0.6.0"
  license "MIT"

  on_macos do
    on_arm do
      url "https://github.com/ailake-io/neural-sgbd/releases/download/v#{version}/nsdb-macos-arm64"
    end
    on_intel do
      url "https://github.com/ailake-io/neural-sgbd/releases/download/v#{version}/nsdb-macos-x86_64"
    end
  end

  on_linux do
    on_intel do
      url "https://github.com/ailake-io/neural-sgbd/releases/download/v#{version}/nsdb-linux-x86_64-static"
    end
  end

  def install
    bin.install Dir["nsdb-*"].first => "nsdb"
  end

  test do
    assert_match version.to_s, shell_output("#{bin}/nsdb --version")
  end
end
