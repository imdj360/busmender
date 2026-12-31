class Busmender < Formula
  desc "Azure Service Bus explorer with a window, command-line tool and MCP server"
  homepage "https://github.com/imdj360/busmender"
  license "MIT"

  on_macos do
    on_arm do
      url "https://github.com/imdj360/busmender/releases/download/v0.8.1/BusMender-0.8.1-macos-arm64.zip"
      sha256 "69ed3ed60e058f205a348479298248af29747ab9a94e54b3353d293a26845a4a"
    end

    depends_on arch: :arm64
    depends_on macos: :sequoia
  end

  on_linux do
    on_intel do
      url "https://github.com/imdj360/busmender/releases/download/v0.8.1/busmender-0.8.1-linux-amd64.tar.gz"
      sha256 "cb6d3294c1f156c4659dc9e967cbd35d591d45276b4fc71c67e95f22633e41a9"
    end

    on_arm do
      url "https://github.com/imdj360/busmender/releases/download/v0.8.1/busmender-0.8.1-linux-arm64.tar.gz"
      sha256 "b84ea648405cf9c7bc2954385dd2249fb47edcb55a2caf8bc2c37ca4b3d34d2f"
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
