class Busmender < Formula
  desc "Azure Service Bus explorer with a window, command-line tool and MCP server"
  homepage "https://github.com/imdj360/busmender"
  license "MIT"

  on_macos do
    on_arm do
      url "https://github.com/imdj360/busmender/releases/download/v0.5.0/BusMender-0.5.0-macos-arm64.zip"
      sha256 "23318f018adc30c2024d21604b925fa17c37ad57e3f7d184ca3769b293eccad0"
    end

    depends_on arch: :arm64
    depends_on macos: :sequoia
  end

  on_linux do
    on_intel do
      url "https://github.com/imdj360/busmender/releases/download/v0.5.0/busmender-0.5.0-linux-amd64.tar.gz"
      sha256 "a17a592df6f89633d3481f9ddf0335ece446a4a9339a65f3dd08dd7020844cbf"
    end

    on_arm do
      url "https://github.com/imdj360/busmender/releases/download/v0.5.0/busmender-0.5.0-linux-arm64.tar.gz"
      sha256 "63dfc5f5fc040a18509e84c6ada764c3ce3364d4385d97bea3d205454d55002d"
    end
  end

  # Changing the library inside the app would break the app's signature.
  preserve_rpath

  def install
    if OS.mac?
      # Metadata of the Finder, which would not match the app's signature.
      rm Dir.glob("**/._*", File::FNM_DOTMATCH)
      # Homebrew enters the only folder of an archive, which is the app itself.
      (prefix/"BusMender.app").install "Contents"
      bin.install_symlink prefix/"BusMender.app/Contents/MacOS/busmender"
    else
      if OS::Linux::Glibc.system_version < "2.36"
        odie "BusMender needs glibc 2.36 or newer, as in Debian 12, Ubuntu 24.04 and Fedora 41."
      end
      libexec.install Dir["*"]
      bin.install_symlink libexec/"busmender"
    end
  end

  def caveats
    if OS.mac?
      <<~EOS
        To open the window:
          open #{opt_prefix}/BusMender.app
        BusMender is not signed with an Apple Developer account.
      EOS
    else
      <<~EOS
        Connecting to Azure needs the CA certificates of your distribution (the ca-certificates package).
      EOS
    end
  end

  test do
    assert_match "orders", shell_output("#{bin}/busmender list --demo")
  end
end
