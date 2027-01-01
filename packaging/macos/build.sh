#!/bin/sh
# Builds "BusMender.app" for Macs without Homebrew, and zips it.
# Needs Blood, Xcode's command line tools, CMake, and qpid-proton from Homebrew for its headers.
set -eu

MIN_MACOS=15.0
VERSION=0.10.0-beta.1
PROTON=0.41.1
PROTON_SHA=03d9ba7f88c62524c125de8b1aff997313dcddb35e98c5a7927c0844842f9121
OPENSSL=3.5.10
OPENSSL_SHA=809c73022dfbda5dc7c6c6908cb838d59cbbace61c02f4e6b5cbf0b3c456ca03

root=$(cd "$(dirname "$0")/../.." && pwd)
work=${WORK_DIR:-$root/target/packaging}
jobs=${JOBS:-$(($(sysctl -n hw.ncpu) / 2))}
app="$work/BusMender.app"
lib=libqpid-proton-core.10.dylib
mkdir -p "$work"
export MACOSX_DEPLOYMENT_TARGET=$MIN_MACOS

fetch() { # file, address, checksum
    [ -f "$work/$1" ] || curl -fsSL --retry 3 -o "$work/$1" "$2"
    echo "$3  $work/$1" | shasum -a 256 -c - >/dev/null || { echo "$1 has the wrong checksum" >&2; exit 1; }
}

# Homebrew's libraries only run on the macOS version they were built on.
if [ ! -f "$work/deps/lib/$lib" ]; then
    fetch openssl.tar.gz "https://github.com/openssl/openssl/releases/download/openssl-$OPENSSL/openssl-$OPENSSL.tar.gz" $OPENSSL_SHA
    fetch proton.tar.gz "https://archive.apache.org/dist/qpid/proton/$PROTON/qpid-proton-$PROTON.tar.gz" $PROTON_SHA
    rm -rf "$work/openssl-$OPENSSL" "$work/qpid-proton-$PROTON" "$work/proton-build"
    tar -xzf "$work/openssl.tar.gz" -C "$work"
    tar -xzf "$work/proton.tar.gz" -C "$work"
    (
        cd "$work/openssl-$OPENSSL"
        ./Configure darwin64-arm64-cc no-shared no-tests no-apps no-docs no-module \
            --prefix="$work/deps" --openssldir=/private/etc/ssl --libdir=lib >"$work/openssl.log"
        make -j"$jobs" >>"$work/openssl.log" 2>&1
        make install_sw >>"$work/openssl.log" 2>&1
    )
    cmake -S "$work/qpid-proton-$PROTON" -B "$work/proton-build" \
        -DCMAKE_BUILD_TYPE=Release -DCMAKE_INSTALL_PREFIX="$work/deps" -DLIB_INSTALL_DIR=lib \
        -DCMAKE_OSX_ARCHITECTURES=arm64 -DCMAKE_OSX_DEPLOYMENT_TARGET=$MIN_MACOS \
        -DCMAKE_POLICY_VERSION_MINIMUM=3.5 \
        -DBUILD_BINDINGS= -DBUILD_TESTING=OFF -DBUILD_EXAMPLES=OFF -DBUILD_TOOLS=OFF -DENABLE_FUZZ_TESTING=OFF \
        -DPROACTOR=none -DSASL_IMPL=none -DSSL_IMPL=openssl \
        -DOPENSSL_ROOT_DIR="$work/deps" -DOPENSSL_USE_STATIC_LIBS=TRUE >"$work/proton.log" 2>&1
    cmake --build "$work/proton-build" --target qpid-proton-core -j"$jobs" >>"$work/proton.log" 2>&1
    built=$(find "$work/proton-build" -name "$lib" | head -1)
    cp -L "$built" "$work/deps/lib/$lib"
fi

rm -rf "$app"
mkdir -p "$app/Contents/MacOS" "$app/Contents/Frameworks" "$app/Contents/Resources/licenses"
cd "$root"
blood build sb_app.main --release -o "$app/Contents/MacOS/busmender-app"
blood build sb_cli.main --release -o "$app/Contents/MacOS/busmender"
cp "$work/deps/lib/$lib" "$app/Contents/Frameworks/"
cp LICENSE "$app/Contents/Resources/licenses/busmender.txt"
cp "$work/qpid-proton-$PROTON/LICENSE.txt" "$app/Contents/Resources/licenses/qpid-proton.txt"
cp "$work/qpid-proton-$PROTON/NOTICE.txt" "$app/Contents/Resources/licenses/qpid-proton-notice.txt"
cp "$work/openssl-$OPENSSL/LICENSE.txt" "$app/Contents/Resources/licenses/openssl.txt"
cp packaging/macos/AppIcon.icns "$app/Contents/Resources/"
sed -e "s/@VERSION@/$VERSION/" -e "s/@MIN_MACOS@/$MIN_MACOS/" packaging/macos/Info.plist >"$app/Contents/Info.plist"

chmod u+w "$app/Contents/Frameworks/$lib"
install_name_tool -id "@rpath/$lib" "$app/Contents/Frameworks/$lib"
for program in busmender-app busmender; do
    file="$app/Contents/MacOS/$program"
    old=$(otool -L "$file" | awk '/libqpid-proton-core/ { print $1 }')
    install_name_tool -change "$old" "@executable_path/../Frameworks/$lib" "$file"
    otool -l "$file" | awk '/LC_RPATH/ { found = 1 } found && $1 == "path" { print $2; found = 0 }' | sort -u | while read -r path; do
        install_name_tool -delete_rpath "$path" "$file"
    done
done

# Without an Apple Developer account, the signature only proves that nothing was damaged.
for file in "Frameworks/$lib" MacOS/busmender; do codesign --force --sign - "$app/Contents/$file"; done
codesign --force --sign - "$app"

for file in "Frameworks/$lib" MacOS/busmender MacOS/busmender-app; do
    if otool -L "$app/Contents/$file" | tail -n +2 | grep -E "/opt/|/usr/local/|$work"; then
        echo "$file still needs a library from this computer" >&2
        exit 1
    fi
    needs=$(otool -l "$app/Contents/$file" | awk '$1 == "minos" { print $2 }')
    [ "$needs" = "$MIN_MACOS" ] || { echo "$file needs macOS $needs" >&2; exit 1; }
done
codesign --verify --deep --strict "$app"

zip="$work/BusMender-$VERSION-macos-arm64.zip"
rm -f "$zip"
ditto -c -k --keepParent "$app" "$zip"
shasum -a 256 "$zip"
