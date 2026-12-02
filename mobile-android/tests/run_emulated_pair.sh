#!/usr/bin/env bash
# Run inside android-emulator-runner after its primary AVD has booted.
set -euo pipefail

script_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
release_apk="$script_dir/../distribution/CatnMice-Launcher.apk"
if [[ ! -f "$release_apk" ]]; then
    echo "The distributed launcher APK is required for the release smoke test." >&2
    exit 1
fi
sdk_dir=${ANDROID_HOME:-${ANDROID_SDK_ROOT:?Set ANDROID_HOME}}
emulator="$sdk_dir/emulator/emulator"
host_serial=${CATNMICE_HOST_SERIAL:-emulator-5554}
guest_port=${CATNMICE_GUEST_PORT:-5556}
guest_serial="emulator-$guest_port"
log_dir=${RUNNER_TEMP:-${TMPDIR:-/tmp}}
guest_log="$log_dir/catnmice-guest-emulator.log"
if adb devices | awk 'NR > 1 {print $1}' | grep -Fxq "$guest_serial"; then
    echo "Guest emulator port $guest_port already has a device." >&2
    exit 1
fi
host_avd=$(adb -s "$host_serial" emu avd name | tr -d '\r' | head -n 1)
avd_home=${ANDROID_AVD_HOME:-$HOME/.android/avd}
host_dir=$(sed -n 's/^path=//p' "$avd_home/$host_avd.ini" | tr -d '\r')
image=$(sed -n 's/^image.sysdir.1[[:space:]]*=[[:space:]]*//p' "$host_dir/config.ini" | tr -d '\r')
image=${image%/}
image=${image#"$sdk_dir/"}
if [[ "$image" != system-images/android-* ]] || [[ ! -d "$sdk_dir/$image" ]]; then
    echo "Could not resolve the installed host system image: $image" >&2
    exit 1
fi
avdmanager=$(command -v avdmanager || find "$sdk_dir/cmdline-tools" -type f -name avdmanager | sort -V | tail -n 1)
guest_avd="catnmice_guest_${GITHUB_RUN_ID:-local}_$$"
printf 'no\n' | "$avdmanager" create avd --name "$guest_avd" --package "${image//\//;}" --device pixel_2
"$emulator" -avd "$guest_avd" -port "$guest_port" -no-window -no-audio -no-metrics \
    -no-boot-anim -no-snapshot -gpu swiftshader_indirect -accel on -memory 1536 -cores 2 \
    -camera-front none -camera-back none >"$guest_log" 2>&1 &
guest_pid=$!
cleanup() {
    if kill -0 "$guest_pid" 2>/dev/null; then
        adb -s "$guest_serial" emu kill >/dev/null 2>&1 || kill "$guest_pid" 2>/dev/null || true
    fi
}
trap cleanup EXIT
deadline=$((SECONDS + 310))
while [[ $(adb -s "$guest_serial" shell getprop sys.boot_completed 2>/dev/null | tr -d '\r' || true) != 1 ]]; do
    if ! kill -0 "$guest_pid" 2>/dev/null || (( SECONDS >= deadline )); then
        tail -n 50 "$guest_log" >&2
        echo "The second Android device did not boot." >&2
        exit 1
    fi
    sleep 2
done
for serial in "$host_serial" "$guest_serial"; do
    adb -s "$serial" shell svc wifi enable
    # Keep an unattended guest visible; the test explicitly puts only the host to sleep.
    adb -s "$serial" shell settings put system screen_off_timeout 1800000
    adb -s "$serial" shell settings put secure immersive_mode_confirmations confirmed
    adb -s "$serial" shell settings put global window_animation_scale 0
    adb -s "$serial" shell settings put global transition_animation_scale 0
    adb -s "$serial" shell settings put global animator_duration_scale 0
    adb -s "$serial" shell input keyevent KEYCODE_WAKEUP
    adb -s "$serial" shell wm dismiss-keyguard
done
CATNMICE_EPHEMERAL_GUEST="$guest_serial" python "$script_dir/android_acceptance.py" \
    --host-serial "$host_serial" --guest-serial "$guest_serial" --auto-wifi --ephemeral-release-apk "$release_apk" "$@"
