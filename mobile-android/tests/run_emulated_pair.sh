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
if ! "$emulator" -list-avds | tr -d '\r' | grep -Fxq "$host_avd"; then
    echo "Could not locate the running host AVD '$host_avd' in the installed AVD list." >&2
    exit 1
fi
"$emulator" -avd "$host_avd" -port "$guest_port" -read-only -no-window -no-audio \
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
    --host-serial "$host_serial" --guest-serial "$guest_serial" --ephemeral-release-apk "$release_apk" "$@"
