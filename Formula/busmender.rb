class Busmender < Formula
  desc "Azure Service Bus explorer with a window, command-line tool and MCP server"
  homepage "https://github.com/imdj360/busmender"
  license "MIT"

  on_macos do
    on_arm do
      url "https://github.com/imdj360/busmender/releases/download/v0.9.0/BusMender-0.9.0-macos-arm64.zip"
      sha256 "e37882d5a1a7e013668da774b1a2e9bb01e39eaa016a76c20a045cafc99b425a"
    end

    depends_on arch: :arm64
    depends_on macos: :sequoia
  end

  on_linux do
    on_intel do
      url "https://github.com/imdj360/busmender/releases/download/v0.9.0/busmender-0.9.0-linux-amd64.tar.gz"
      sha256 "029e544eb6ce1aeab989b38d418ec3960cb80839ccb6fc52cdcfbaf360ed1b93"
    end

    on_arm do
      url "https://github.com/imdj360/busmender/releases/download/v0.9.0/busmender-0.9.0-linux-arm64.tar.gz"
      sha256 "502c6a1f28f7a0dd445b620cdb05c0af0dedacf0336fa3a35ec6407951268c74"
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
