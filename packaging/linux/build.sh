#!/bin/sh
# Builds the `busmender` command line for Linux in Docker: build.sh [arm64|amd64]
set -eu

VERSION=0.10.0-beta.1
arch=${1:-$(docker version --format '{{.Server.Arch}}')}
root=$(cd "$(dirname "$0")/../.." && pwd)
work=${WORK_DIR:-$root/target/packaging}
context=$(mktemp -d)
trap 'rm -rf "$context"' EXIT

mkdir -p "$work"
cd "$root"
git ls-files -co --exclude-standard | tar -cf - -T - | tar -xf - -C "$context"
docker build --platform "linux/$arch" -f packaging/linux/Dockerfile --output "type=local,dest=$context/out" "$context"
mv "$context/out/busmender.tar.gz" "$work/busmender-$VERSION-linux-$arch.tar.gz"
shasum -a 256 "$work/busmender-$VERSION-linux-$arch.tar.gz"
