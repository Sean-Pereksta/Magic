#!/usr/bin/env bash
# Build with Android SDK 35, build-tools 36.1.0, JDK 17+ and zip.
set -euo pipefail
cd "$(dirname "$0")"
tools=${BUILD_TOOLS:-"${ANDROID_HOME:?}/build-tools/36.1.0"}
platform=${ANDROID_JAR:-"${ANDROID_HOME:?}/platforms/android-35/android.jar"}
root=$(realpath ../..)
web="$root/game/nfl-radio"
build=$(mktemp -d)
trap 'rm -rf "$build"' EXIT
mkdir -p "$build"/{classes,assets/game/nfl-radio}
cp "$web/../nfl-radio.html" "$build/assets/game/"
for file in "$web"/*.{mjs,js,css,json}; do
  case "$file" in *.test.mjs|*smoke.mjs|*/app.mjs) continue;; esac
  cp "$file" "$build/assets/game/nfl-radio/"
done
cp -R "$web/vendor" "$build/assets/game/nfl-radio/"
"$tools/aapt2" compile --dir res -o "$build/res.zip"
"$tools/aapt2" link -o "$build/base.apk" -I "$platform" --manifest AndroidManifest.xml -A "$build/assets" "$build/res.zip"
java com.sun.tools.javac.Main -source 8 -target 8 -bootclasspath "$platform:$tools/core-lambda-stubs.jar" -d "$build/classes" src/*.java
"$tools/d8" --min-api 28 --lib "$platform" --output "$build" "$build"/classes/com/catnmice/nflradio/*.class
(cd "$build" && zip -q base.apk classes.dex)
"$tools/zipalign" -f 4 "$build/base.apk" "$build/aligned.apk"
if [[ -z ${RADIO_KEYSTORE:-} ]]; then
  mkdir -p "$root/work"
  cp "$build/aligned.apk" "$root/work/NFL-Radio-unsigned.apk"
  exit
fi
"$tools/apksigner" sign --ks "$RADIO_KEYSTORE" --ks-key-alias radio --ks-pass file:"${RADIO_PASS_FILE:?}" --out "$build/NFL-Radio.apk" "$build/aligned.apk"
"$tools/apksigner" verify --verbose --print-certs "$build/NFL-Radio.apk"
"$tools/zipalign" -c 4 "$build/NFL-Radio.apk"
cp "$build/NFL-Radio.apk" "$web/"
