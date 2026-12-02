"""Optional live Quick Tunnel exercise for the Android host. See --help for the CI report gate."""

import argparse
import contextlib
import hashlib
import hmac
import json
import math
import os
import re
import shutil
import subprocess
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path

FLAG = "CATNMICE_TEST_CLOUDFLARE"
QUICK = re.compile(rb"https://[a-z0-9]+(?:-[a-z0-9]+)*\.trycloudflare\.com\b")
MAX_BODY = 128 * 1024


class NoRedirects(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


HTTP = urllib.request.build_opener(NoRedirects())
LOOPBACK = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirects())


def fetch(url, *, data=None, seat=None, timeout=5):
    headers = {"Cache-Control": "no-store", "User-Agent": "CatnMice-Android-Acceptance/1"}
    if data is not None:
        headers.update({"Content-Type": "text/plain", "X-Orbit-Client": "1"})
    if seat:
        headers["X-Orbit-Seat"] = seat
    request = urllib.request.Request(url, data=data, headers=headers)
    client = LOOPBACK if url.startswith("http://127.0.0.1:") else HTTP
    with client.open(request, timeout=timeout) as response:
        body = response.read(MAX_BODY + 1)
        if len(body) > MAX_BODY or response.status != 200:
            raise AssertionError("Invalid game server response")
        return body


def reason(error):
    # Do not publish temporary hostname, private invitation path, challenge or seat credentials.
    if isinstance(error, urllib.error.HTTPError):
        return "HTTP " + str(error.code)
    if isinstance(error, urllib.error.URLError):
        return "Connection failure (" + type(error.reason).__name__ + ")"
    if isinstance(error, AssertionError):
        return str(error)
    return type(error).__name__


@contextlib.contextmanager
def tunnel(executable, local_origin):
    with tempfile.TemporaryDirectory(prefix="catnmice-tunnel-") as folder:
        output = Path(folder, "cloudflared.log")
        with output.open("wb") as log:
            process = subprocess.Popen([executable, "tunnel", "--url", local_origin],
                                       stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT)
            try:
                deadline = time.monotonic() + 50
                while time.monotonic() < deadline:
                    match = QUICK.search(output.read_bytes()[-16000:])
                    if match:
                        yield match[0].decode("ascii")
                        return
                    if process.poll() is not None:
                        detail = output.read_bytes()[-16000:].decode("utf-8", "replace").lower()
                        # Log a bounded category, keeping temporary URLs and room data local.
                        status = re.search(r"provisioning failed with status (\d{3})", detail)
                        category = next((label for phrase,label in (
                            ("no such host","DNS resolution"), ("i/o timeout","connection timed out"),
                            ("certificate","certificate validation"),("connection refused","connection refused"),
                            ("flag provided but not defined","unsupported client flag"),
                            ("failed to request quick tunnel","Cloudflare provisioning connection"),
                            ("quick tunnel provisioning failed","Cloudflare provisioning response"))
                            if phrase in detail), "unclassified cloudflared startup error")
                        if status:
                            category = "Cloudflare provisioning HTTP " + status[1]
                        raise AssertionError("Quick Tunnel could not allocate a public hostname (exit "
                                             + str(process.returncode) + ", " + category + ")")
                    time.sleep(.4)
                raise AssertionError("Quick Tunnel did not allocate a public hostname within 50 seconds")
            finally:
                if process.poll() is None:
                    process.terminate()
                    try:
                        process.wait(timeout=6)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait(timeout=5)


def await_challenge(public_base, token):
    deadline = time.monotonic() + 70
    failure = "No reply"
    while time.monotonic() < deadline:
        try:
            remote = fetch(public_base + "probe", timeout=4)
        except (OSError, urllib.error.URLError, TimeoutError) as error:
            failure = reason(error)
        else:
            if hmac.compare_digest(token, remote):
                return
            raise AssertionError("The public URL served a different room challenge")
        time.sleep(1)
    raise AssertionError("No verified room challenge from Cloudflare within 70 seconds (" + failure + ")")


def exercise_guest(local_base, public_base):
    # Hash the whole shipped entry point, so an interstitial with the same title cannot pass.
    expected_page = fetch(local_base)
    if b"<title>Lantern Relay</title>" not in expected_page or not hmac.compare_digest(
            expected_page, fetch(public_base)):
        raise AssertionError("Public request did not serve the installed game entry point")
    seat = json.loads(fetch(public_base + "join", data=b"Tunnel Pilot"))
    seat_id, token = seat["id"], seat["token"]
    if not isinstance(seat_id, int) or not re.fullmatch(r"[a-f0-9]{48}", token):
        raise AssertionError("Invalid guest seat")
    def actor(base):
        players = json.loads(fetch(base + "state", seat=token))["players"]
        return next(player for player in players if player["id"] == seat_id and player["name"] == "Tunnel Pilot")
    start = actor(public_base)
    destination = b"900,300" if start["x"] < 500 else b"100,300"
    fetch(public_base + "move", data=destination, seat=token)
    deadline = time.monotonic() + 12
    while time.monotonic() < deadline:
        local, remote = actor(local_base), actor(public_base)
        distance = min(math.hypot(p["x"] - start["x"], p["y"] - start["y"]) for p in (local, remote))
        if distance >= 50:
            return {"entrySha256": hashlib.sha256(expected_page).hexdigest(),
                    "publicGuestJoined": True, "movementObservedOnPhoneAndTunnel": True,
                    "minimumMovementGameUnits": round(distance)}
        time.sleep(.2)
    raise AssertionError("Remote guest movement was not observed through both the phone and tunnel endpoints")


def run_if_enabled(host, room_port, room_path):
    if os.environ.get(FLAG) != "1":
        return {"status": "skipped", "reason": FLAG + " disabled"}
    started = time.monotonic()
    report = {"status": "failed", "transport": "Cloudflare Quick Tunnel to Android over ADB"}
    stage = "configuration"
    try:
        executable = shutil.which("cloudflared")
        if not executable:
            raise AssertionError("cloudflared executable unavailable")
        if not re.fullmatch(r"/r/[0-9a-f]{16}/", room_path):
            raise AssertionError("Invalid Android lobby invitation path")
        report["client"] = subprocess.check_output([executable, "--version"], timeout=5, text=True).strip()[:120]
        with contextlib.ExitStack() as cleanup:
            port = host.forward("tcp:" + str(room_port))
            # Android.close() also removes remaining forwards if a test is interrupted.
            def remove_forward():
                host.cmd("forward", "--remove", "tcp:" + port, check=False)
                if port in host.forwards:
                    host.forwards.remove(port)
            cleanup.callback(remove_forward)
            local = "http://127.0.0.1:" + port
            stage = "phone challenge"
            token = fetch(local + room_path + "probe")
            if not re.fullmatch(rb"[0-9a-f]{48}", token):
                raise AssertionError("Android returned an invalid room challenge")
            stage = "tunnel allocation"
            origin = cleanup.enter_context(tunnel(executable, local))
            stage = "public challenge"
            await_challenge(origin + room_path, token)
            report["matchedActiveRoom"] = True
            stage = "gameplay"
            report.update(exercise_guest(local + room_path, origin + room_path))
        report.update(status="passed", temporaryTunnelClosed=True)
    except Exception as error:
        report.update(stage=stage, error=reason(error))
    report["seconds"] = round(time.monotonic() - started, 2)
    return report


def main():
    parser = argparse.ArgumentParser(description="Require an explicitly enabled live Cloudflare result from Android acceptance.")
    parser.add_argument("--check-report", type=Path, required=True)
    args = parser.parse_args()
    result = json.loads(args.check_report.read_text(encoding="utf-8")).get("cloudflare", {})
    print(json.dumps(result, indent=2))
    return 0 if result.get("status") == "passed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
