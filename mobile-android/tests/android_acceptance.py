"""Exercise real Launcher UI, multiplayer, lifecycle and signed upgrade on a fresh Android device.

Requires adb, Python 3.9+, websocket-client, and a Chromium binary for desktop guest mode.
Pass --guest-serial to use a second Android device and --lan to use real Wi-Fi transport.
The harness refuses to overwrite an existing installation on either test device.
"""

import argparse
import contextlib
import hashlib
import json
import io
import math
import os
import re
import shlex
import shutil
import subprocess
import tempfile
import time
import urllib.request
import xml.etree.ElementTree as ET
import zipfile
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit

import websocket

PACKAGE = "com.catnmice.launcher"
HOST = "QA Host"
GUEST = "QA Guest"
SAVE = "Keeper Nine"
GAME = "lantern-relay"


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def wait(description, predicate, timeout=30):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        result = predicate()
        # Leaf controls in ElementTree are falsey even when UIAutomator found the button.
        if isinstance(result, ET.Element) or result:
            return result
        time.sleep(0.4)
    raise AssertionError("Timed out waiting for " + description)


def http_json(url):
    with urllib.request.urlopen(url, timeout=4) as response:
        return json.load(response)


class Android:
    def __init__(self, serial=None):
        self.prefix = ["adb"] + (["-s", serial] if serial else [])
        self.forwards = []
        self.reverses = []

    def run(self, *args, check=True):
        result = subprocess.run(self.prefix + list(args), capture_output=True, timeout=45)
        if check and result.returncode:
            details = (result.stderr or result.stdout).decode(errors="replace").strip()[:1000]
            raise RuntimeError("adb " + args[0] + ": " + details)
        return result.stdout

    def cmd(self, *args, check=True):
        return self.run(*args, check=check).decode(errors="replace").strip()

    def shell(self, *args):
        return self.cmd("shell", *args)

    def forward(self, endpoint):
        port = self.cmd("forward", "tcp:0", endpoint)
        require(port.isdigit(), "ADB did not allocate a forwarding port")
        self.forwards.append(port)
        return port

    def reverse(self, host_port):
        port = self.cmd("reverse", "tcp:0", "tcp:" + host_port)
        require(port.isdigit(), "ADB did not allocate a guest port")
        self.reverses.append(port)
        return port

    def close(self):
        for port in self.forwards:
            self.cmd("forward", "--remove", "tcp:" + port, check=False)
        for port in self.reverses:
            self.cmd("reverse", "--remove", "tcp:" + port, check=False)

    def fresh_install(self, apk):
        require(not self.cmd("shell", "pm", "path", PACKAGE, check=False), "Use a fresh device. CatnMice Launcher is already installed.")
        require("Success" in self.cmd("install", "-t", apk), "Initial APK installation failed")
        if int(self.shell("getprop", "ro.build.version.sdk")) >= 33:
            self.shell("pm", "grant", PACKAGE, "android.permission.POST_NOTIFICATIONS")
        self.shell("input", "keyevent", "KEYCODE_WAKEUP")
        self.shell("wm", "dismiss-keyguard")
        self.main()
        emulated = "1" in (self.shell("getprop","ro.kernel.qemu"),self.shell("getprop","ro.boot.qemu"))
        recovered = False
        def ready():
            nonlocal recovered
            state = self.shell("dumpsys","window","displays")
            focus = re.search(r"mCurrentFocus=([^\n]+)",state)
            if not focus:
                return False
            if (emulated and not recovered and
                    re.search(r"\bu0 Application Not Responding: com\.google\.android\.apps\.nexuslauncher\}$",focus[1]) and
                    re.search(r"mFocusedApp=[^\n]+com\.catnmice\.launcher/\.MainActivity",state)):
                recovered = True
                self.shell("am","force-stop","com.google.android.apps.nexuslauncher")
                self.main()
                return False
            return (PACKAGE + "/" in focus[1] and ".MainActivity" in focus[1]
                    and any(n.get("text","") == "Library" for n in self.nodes()))
        wait("unobstructed CatnMice MainActivity after initial install", ready)

    def main(self):
        # Plain am start may bring the existing task (including its current game)
        # to the front without switching to the launcher activity.
        result = self.shell("am", "start", "-W", "--activity-clear-top", "--activity-single-top",
                            "-n", PACKAGE + "/.MainActivity")
        require("Error:" not in result and "Exception" not in result, "MainActivity launch failed: " + result)

    def return_to_library(self):
        self.main()
        def focused():
            state = self.shell("dumpsys","window","displays")
            return bool(re.search(r"mCurrentFocus=[^\n]*com\.catnmice\.launcher/(?:com\.catnmice\.launcher)?\.MainActivity",state))
        wait("native launcher focused",focused)
        self.control("Library")
        self.control("Installed games only",tap=False)

    def nodes(self):
        self.shell("uiautomator", "dump", "/sdcard/catnmice-qa.xml")
        return list(ET.fromstring(self.cmd("exec-out", "cat", "/sdcard/catnmice-qa.xml")).iter("node"))

    def diagnostics(self, artifact):
        result = {}
        def capture(key, collect):
            try:
                result[key] = collect()
            except Exception as error:
                result[key + "Error"] = str(error)[:500]
        def lines(args, pattern, count=12):
            output = self.cmd(*args,check=False)
            return [line.strip()[:350] for line in output.splitlines() if re.search(pattern, line)][:count]
        capture("adbState",lambda:self.cmd("get-state",check=False))
        capture("currentUser",lambda:self.shell("am","get-current-user"))
        capture("bootCompleted",lambda:self.shell("getprop","sys.boot_completed"))
        capture("deviceProvisioned",lambda:self.shell("settings","get","global","device_provisioned"))
        capture("userSetupComplete",lambda:self.shell("settings","get","secure","user_setup_complete"))
        capture("process",lambda:self.cmd("shell","pidof",PACKAGE,check=False))
        capture("focusedWindow",lambda:lines(("shell","dumpsys","window","displays"),r"mCurrentFocus=|mFocusedApp="))
        capture("activity",lambda:lines(("shell","dumpsys","activity","activities"),r"(?:mResumedActivity|topResumedActivity|ResumedActivity)[:=]"))
        capture("power",lambda:lines(("shell","dumpsys","power"),r"mWakefulness=|Display Power: state=|mInteractive="))
        capture("keyguard",lambda:lines(("shell","dumpsys","window","policy"),r"isKeyguardShowing=|mShowingLockscreen=|showingAndNotOccluded=|inputRestricted=|mKeyguardOccluded="))
        capture("package",lambda:lines(("shell","dumpsys","package",PACKAGE),r"versionCode=|POST_NOTIFICATIONS: granted=|User \d+:.*installed="))
        capture("visibleNodes",lambda:[{
            "text":re.sub(r"/r/[0-9a-f]+/?","/r/[room]/",n.get("text","")[:100]),
            "description":n.get("content-desc","")[:80],
            "class":n.get("class","").rsplit(".",1)[-1],
            "bounds":n.get("bounds","")
        } for n in self.nodes() if n.get("package","") in (PACKAGE,"com.android.permissioncontroller","com.android.systemui")
            and (n.get("text") or n.get("content-desc") or n.get("clickable") == "true")][:35])
        def crash():
            logs = self.cmd("logcat","-b","crash","-d","-t","150",check=False).splitlines()
            for index,line in reversed(list(enumerate(logs))):
                if "Process: " + PACKAGE in line:
                    return [line[:480] for line in logs[max(0,index-1):index+28]]
            return []
        capture("launcherCrash", crash)
        def anr():
            status = self.cmd("shell","dumpsys","activity","lastanr",check=False)[:5000]
            if PACKAGE not in status:
                return None
            reason = [l.strip()[:700] for l in status.splitlines() if
                      re.search(r"ANR in|Reason:|Subject:|ErrorId:|CPU usage", l)][:8]
            entry = self.cmd("shell","dumpsys","dropbox","--print","data_app_anr",check=False)
            records = entry.split("Process: ")
            match = next((data for data in reversed(records) if data.startswith(PACKAGE+"\n")), "")
            main = re.search(r'^"main"[^\n]*\n(?:  [^\n]*\n){1,30}',match,re.M)
            return {"reason":reason,"main":main.group(0)[:3200] if main else ""}
        capture("launcherAnr", anr)
        if self.shell("getprop","ro.kernel.qemu") == "1" or PACKAGE in str(result.get("focusedWindow",[])):
            def screenshot():
                png = self.run("exec-out","screencap","-p")
                require(png.startswith(b"\x89PNG"), "Screenshot unavailable")
                artifact.parent.mkdir(parents=True,exist_ok=True)
                artifact.write_bytes(png)
                return artifact.name
            capture("screenshot", screenshot)
        return result

    def tap(self, node):
        values = list(map(int, re.findall(r"\d+", node.get("bounds", ""))))
        require(len(values) == 4, "Control has no screen coordinates")
        l, t, r, b = values
        self.shell("input", "tap", str((l + r) // 2), str((t + b) // 2))

    def control(self, label, scroll=False, tap=True):
        expected = label.casefold()
        def find():
            nodes = self.nodes()
            found = [n for n in nodes if expected in (n.get("text", "").casefold(), n.get("content-desc", "").casefold())
                     and n.get("enabled") == "true"]
            if found:
                # The tab and the page title may have identical text.
                return next((n for n in found if n.get("clickable") == "true"), found[0])
            if scroll:
                sizes = re.findall(r"(\d+)x(\d+)", self.shell("wm", "size"))
                w, h = map(int, sizes[-1])
                self.shell("input", "swipe", str(w//2), str(h*3//4), str(w//2), str(h//3), "320")
            return None
        node = wait("UI control " + label, find)
        if tap:
            self.tap(node)
        return node

    def scroll_top(self):
        # The library remembers its previous scroll position between games.
        sizes = re.findall(r"(\d+)x(\d+)", self.shell("wm", "size"))
        w, h = map(int, sizes[-1])
        for _ in range(5):
            self.shell("input","swipe",str(w//2),str(h//3),str(w//2),str(h*3//4),"80")

    def enter_field(self, value, label=None):
        """Read back the real EditText and retry dropped emulated keyboard events."""
        def field():
            return next((n for n in self.nodes() if n.get("class") == "android.widget.EditText"
                         and (not label or n.get("content-desc","") == label)), None)
        for attempt in range(5):
            node = field()
            if node is None and label == "Search games":
                self.main()
                self.scroll_top()
                node = wait("catalog search field", field)
            require(node is not None,"Expected input field is not visible")
            existing = node.get("text","")
            if existing == value:
                return
            if node.get("focused") != "true":
                self.tap(node)
                node = wait("input focus",lambda:next((n for n in self.nodes()
                          if n.get("class") == "android.widget.EditText" and n.get("focused") == "true"
                          and (not label or n.get("content-desc") == label)),None))
                existing = node.get("text","")
            self.shell("input","keyevent","KEYCODE_MOVE_END")
            if not value.startswith(existing):
                self.shell("input","keyevent",*(["KEYCODE_DEL"] * min(len(existing),180)))
                existing = ""
            remaining = value[len(existing):]
            for start in range(0,len(remaining),8):
                self.shell("input","text",shlex.quote(remaining[start:start+8].replace(" ","%s")))
            time.sleep(.15*(attempt+1))
        node = field()
        require(node is not None and node.get("text") == value,"Android text input did not match the requested field value")

    def search_game(self, title):
        if not any(n.get("content-desc") == "Search games" for n in self.nodes()):
            self.scroll_top()
        query = max(re.findall(r"[a-zA-Z0-9]+(?: [a-zA-Z0-9]+)*", title),key=len)
        self.enter_field(query,label="Search games")
        if re.search(r"mInputShown=true\b", self.shell("dumpsys","input_method")):
            self.shell("input","keyevent","KEYCODE_BACK")

    def find_release_game(self):
        self.scroll_top()
        if any(n.get("content-desc") == "Search games" for n in self.nodes()):
            self.search_game("Lantern Relay")

    def assert_game_window(self, stage):
        def immersive():
            # Query WindowManager's applied display state, including transient system bars.
            windows = self.shell("dumpsys","window","displays")
            focus = re.search(r"mCurrentFocus=([^\n]+)", windows)
            if not focus or not re.search(r"com\.catnmice\.launcher/(?:com\.catnmice\.launcher)?\.GameActivity",focus[1]):
                return False
            state = windows.partition("WindowInsetsStateController")[2].partition("Control map:")[0]
            bars = re.findall(r"InsetsSource[^\n]*?type=(statusBars|navigationBars|ITYPE_STATUS_BAR|ITYPE_NAVIGATION_BAR)\b[^\n]*?\bvisible=(true|false)", state)
            status = [visible for name,visible in bars if name in ("statusBars","ITYPE_STATUS_BAR")]
            nav = [visible for name,visible in bars if name in ("navigationBars","ITYPE_NAVIGATION_BAR")]
            return bool(status and nav and all(v == "false" for v in status + nav))
        wait(stage + ": focused Launcher GameActivity with both system bars hidden", immersive, timeout=18)

    def webview(self, url_matches):
        pid = wait("Launcher process", lambda: self.cmd("shell", "pidof", PACKAGE, check=False))
        port = self.forward("localabstract:webview_devtools_remote_" + pid.split()[0])
        return devtools(port, url_matches)

    def version(self):
        return int(re.search(r"versionCode=(\d+)", self.shell("dumpsys", "package", PACKAGE))[1])

    def pack_digest(self):
        base = "files/mobile-library/games/" + GAME
        def read(path):
            return self.run("exec-out", "run-as", PACKAGE, "cat", path)
        raw = read(base + "/active.json")
        info = json.loads(raw)
        directory = base + "/releases/" + str(info["version"]) + "-" + info["sha256"] + "/"
        entry = read(directory + info["entry"])
        require(b"<html" in entry.lower(), "Installed game entry is missing")
        return hashlib.sha256(raw + entry).hexdigest()

    def is_asleep(self):
        power = self.shell("dumpsys", "power")
        return bool(re.search(r"mWakefulness=Asleep|Display Power: state=OFF|mInteractive=false", power))

    def wifi_address(self):
        routes = self.shell("ip", "-4", "addr", "show", "wlan0")
        ip = re.search(r"\binet (\d+\.\d+\.\d+\.\d+)/", routes)
        require(ip is not None, "No Wi-Fi IPv4 address on the Android host")
        return ip[1]

    def notification_stop(self):
        self.shell("cmd", "statusbar", "expand-notifications")
        def action():
            nodes = self.nodes()
            for node in nodes:
                if any("stop server" == node.get(field, "").casefold() for field in ("text","content-desc")):
                    self.tap(node)
                    return True
            # Android groups a collapsed service notification's chevron with its status text.
            template = next((n for n in nodes if any("catnmice game server" in c.get("text", "").casefold()
                            for c in n.iter("node")) and n.get("resource-id","").endswith("/expandableNotificationRow")), None)
            scope = template.iter("node") if template is not None else nodes
            expand = next((n for n in scope if n.get("resource-id","").rsplit("/",1)[-1] in
                           ("expand_button", "expand_button_container") or
                           "expand" in n.get("content-desc","").casefold() and n.get("clickable") == "true"), None)
            if expand is not None:
                self.tap(expand)
            return False
        wait("Stop Server notification action", action, timeout=25)
        self.shell("cmd", "statusbar", "collapse")


class Page:
    def __init__(self, url):
        self.socket = websocket.create_connection(url, timeout=30, suppress_origin=True)
        self.seq = 0

    def close(self):
        self.socket.close()

    def command(self, method, params):
        self.seq += 1
        self.socket.send(json.dumps({"id": self.seq, "method": method, "params": params}))
        while True:
            reply = json.loads(self.socket.recv())
            if reply.get("id") == self.seq:
                require("error" not in reply, "DevTools call failed: " + str(reply.get("error")))
                return reply.get("result", {})

    def js(self, expression, user_gesture=False):
        reply = self.command("Runtime.evaluate", {"expression": expression, "awaitPromise": True, "returnByValue": True, "userGesture":user_gesture})
        require("exceptionDetails" not in reply, "Browser evaluation failed: " + str(reply.get("exceptionDetails", {}).get("text")))
        return reply["result"].get("value")

    def join(self, name):
        try:
            wait("game client initialization",lambda:self.js("""document.readyState === 'complete' &&
                !!document.querySelector('#launch') && !!document.querySelector('#mode')?.textContent.trim() &&
                ['Solo flight','Phone-hosted room'].includes(document.querySelector('#status')?.textContent)"""))
            self.js("document.getElementById('name').value=" + json.dumps(name) + ";document.getElementById('launch').click()")
            def entered():
                error = self.js("document.querySelector('#error')?.textContent")
                require(not error,"Game rejected entry: " + str(error))
                return self.js("document.querySelector('#panel')?.hidden")
            wait("player entering the arena", entered)
        except Exception as error:
            diagnostic = self.js("""(() => {
                const read = id => document.getElementById(id)?.textContent.slice(0,110);
                return {origin:location.origin,path:location.pathname.replace(/\\/r\\/[a-f0-9]+/i,'/r/[room]'),
                    ready:document.readyState,mode:read('mode'),status:read('status'),error:read('error'),
                    formHidden:document.querySelector('#panel')?.hidden, enterDisabled:document.querySelector('#launch')?.disabled,
                    scripts:[...document.scripts].map(s=>new URL(s.src).pathname.split('/').pop()),
                    loads:performance.getEntriesByType('resource').slice(-12).map(r=>({
                        resource:new URL(r.name).pathname.split('/').pop(),http:r.responseStatus||null,
                        ms:Math.round(r.duration)}))};
                })()""")
            raise AssertionError(name + ": " + str(error) + "; page=" + json.dumps(diagnostic)) from error

    def fly(self, x):
        coords = self.js(f"(() => {{ const r=document.getElementById('arena').getBoundingClientRect(); "
                         f"return {{x:r.x+r.width*{x}, y:r.y+r.height*.55}}; }})()")
        for action in ("mousePressed", "mouseReleased"):
            self.command("Input.dispatchMouseEvent", {"type":action, **coords, "button":"left","clickCount":1})

    def state(self):
        return self.js("""(async () => {
          const key = 'orbit-seat-' + location.pathname.split('/')[2];
          const response = await fetch('state', {headers:{'X-Orbit-Seat':localStorage.getItem(key)}});
          if (!response.ok) throw Error('state ' + response.status);
          return response.json();
        })()""")


def devtools(port, acceptable):
    def target():
        try:
            pages = http_json("http://127.0.0.1:" + port + "/json/list")
            return next((p for p in pages if p.get("type") == "page" and acceptable(p.get("url",""))), None)
        except (OSError, ValueError):
            return None
    info = wait("debuggable game WebView", target)
    parts = urlsplit(info["webSocketDebuggerUrl"])
    return Page(urlunsplit(("ws", "127.0.0.1:" + port, parts.path, parts.query, "")))


@contextlib.contextmanager
def desktop_guest(chrome):
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as profile:
        args = [chrome, "--headless=new", "--no-sandbox", "--disable-dev-shm-usage", "--remote-debugging-port=0",
                "--no-first-run", "--user-data-dir=" + profile, "--window-size=1000,740", "about:blank"]
        proc = subprocess.Popen(args, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        try:
            marker = Path(profile, "DevToolsActivePort")
            wait("desktop guest Chrome", lambda: marker.exists() and marker.stat().st_size)
            with contextlib.closing(devtools(marker.read_text().splitlines()[0], lambda _: True)) as page:
                yield page
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=8)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()


def take_seats(page):
    players = {p["name"]:p for p in page.state()["players"]}
    return players if HOST in players and GUEST in players else None


def movement(actor, observer, name, stage):
    before = take_seats(observer)[name]
    actor.fly(.80 if before["x"] < 500 else .15)
    def moved():
        after = take_seats(observer)[name]
        require(after["id"] == before["id"], stage + ": player seat changed")
        return math.dist((before["x"], before["y"]), (after["x"], after["y"])) > 50
    wait(stage + " movement in shared state", moved, timeout=8)


def continuity(guest, identities, seconds, stage):
    """Exercise the real guest page throughout, with a bounded gap between successful polls."""
    start = time.monotonic()
    samples = 0
    last = start
    first_clock = None
    while time.monotonic() - start < seconds:
        state = guest.state()
        require({p["name"]:p["id"] for p in state["players"]} == identities, stage + ": a player dropped or rejoined")
        now = time.monotonic()
        require(now - last < 5, stage + ": guest updates stalled")
        last = now
        clock = (state["round"], state["left"])
        if first_clock is None:
            first_clock = clock
        if samples % 10 == 0:
            movement(guest, guest, GUEST, stage)
        samples += 1
        time.sleep(.6)
    require(samples >= 3 and first_clock != clock, stage + ": game clock did not advance")
    return {"samples":samples, "seconds":round(time.monotonic()-start, 1)}


def fullscreen_library(host, apk, report):
    with zipfile.ZipFile(apk) as bundle:
        catalog = json.loads(bundle.read("assets/catalog.json"))
        online = json.loads(bundle.read("assets/catalog-online.json"))["games"]
        embedded = set(bundle.namelist())
    packs = catalog["games"]
    bundled = [g for g in packs if "assets/packs/" + g["id"] + ".zip" in embedded]
    downloads = [g for g in packs if g not in bundled]
    # Exercise original and new packs, the on-demand install route and an online
    # game without repeatedly installing the entire catalog on each emulator.
    original = {"lantern-relay", "spelltower", "balatlesolo", "cardrealms", "orbitbloom"}
    selected = [g for g in bundled if g["id"] in original]
    selected += [g for g in bundled if g["id"] not in original][:1]
    selected += downloads[:1]
    tested = []
    result = report["fullscreenGames"] = {"installedGamesTested":tested,"embeddedCount":len(bundled),
        "onDemandCount":len(downloads),"onlineCount":len(online)}
    for game in selected:
        title = game["title"]
        result["checking"] = title
        result["step"] = "search catalog"
        host.search_game(title)
        pointer = "files/mobile-library/games/" + game["id"] + "/active.json"
        if not host.cmd("exec-out","run-as",PACKAGE,"ls",pointer,check=False).strip().endswith(pointer):
            result["step"] = "install game"
            host.control("Download " + title, scroll=True)
        result["step"] = "open installed game"
        host.control("Play " + title, scroll=True)
        host.assert_game_window(title)
        result["step"] = "read game document"
        with contextlib.closing(host.webview(lambda u: urlsplit(u).hostname == game["id"] + ".games.catnmice.invalid")) as page:
            wait(title + " playable document", lambda:page.js("document.readyState === 'complete' && !!document.body && document.body.childElementCount > 0"))
            host.assert_game_window(title)
            tested.append(title)
        result["step"] = "return to launcher"
        host.return_to_library()
    require(bool(online), "Online title catalog is empty")
    remote = next((row for row in online if row["id"] == "biblegame"), online[0])
    def normalized(text):
        return re.sub("[^a-z0-9]", "", text.lower())
    pack = next((row for row in packs if normalized(row["id"]) == normalized(remote["id"])
                 or normalized(row["title"]) == normalized(remote["title"])), None)
    label = (pack or remote)["title"]
    result["checking"] = label + " online"
    result["step"] = "open online game"
    host.search_game(label)
    host.control("Play " + label + " online", scroll=True)
    expected = urlsplit(remote["url"])
    with contextlib.closing(host.webview(lambda u: (
            urlsplit(u).hostname == expected.hostname and urlsplit(u).path == expected.path))) as page:
        wait("online game document", lambda: page.js(
            "document.readyState === 'complete' && document.body?.childElementCount > 0 && "
            "location.protocol === 'https:' && !document.getElementById('main-frame-error')"))
        host.assert_game_window(remote["title"])
    host.return_to_library()
    result.pop("checking")
    result.pop("step")
    result["onlineGameTested"] = remote["title"]


def distributed_release_smoke(guest, args):
    require(guest is not None and args.guest_serial == os.environ.get("CATNMICE_EPHEMERAL_GUEST"),
            "Release replacement is restricted to the guest created by run_emulated_pair.sh")
    require(re.fullmatch(r"emulator-\d+", args.guest_serial) and
            "1" in (guest.shell("getprop","ro.kernel.qemu"), guest.shell("getprop","ro.boot.qemu")),
            "Release replacement requires an ephemeral Android emulator")
    def installed_digest():
        paths = [p.removeprefix("package:") for p in guest.shell("pm","path",PACKAGE).splitlines()
                 if p.startswith("package:") and p.endswith("/base.apk")]
        require(len(paths) == 1, "Could not identify the installed base APK")
        return guest.shell("sha256sum",paths[0]).split()[0]
    base_digest = hashlib.sha256(Path(args.base_apk).read_bytes()).hexdigest()
    require(installed_digest() == base_digest, "Guest does not contain the QA fixture installed by this run")
    release = Path(args.ephemeral_release_apk)
    descriptor = json.loads(release.with_name("launcher.json").read_text(encoding="utf-8"))
    release_digest = hashlib.sha256(release.read_bytes()).hexdigest()
    require(release_digest == descriptor["sha256"], "Distributed APK checksum disagreement")

    # Use release UI on the disposable device. Neither signed release exposes DevTools.
    from PIL import Image, ImageChops
    def colored_bounds(color):
        with Image.open(io.BytesIO(guest.run("exec-out","screencap","-p"))) as image:
            rgb = image.convert("RGB")
            r,g,b = ImageChops.difference(rgb,Image.new("RGB",rgb.size,color)).split()
            mask = ImageChops.lighter(ImageChops.lighter(r,g),b).point(lambda v:255 if v < 6 else 0)
            return rgb.size,mask.getbbox(),mask.histogram()[255]
    def button_and_frame():
        (w,h),bounds,count = colored_bounds((184,234,214))
        if bounds and count > 1350:
            left,top,right,bottom = bounds
            if right-left > w*.34 and bottom-top < h*.14:
                return ((left+right)//2,(top+bottom)//2,bottom-top)

    def hide_keyboard():
        if re.search(r"mInputShown=true\b", guest.shell("dumpsys","input_method")):
            guest.shell("input","keyevent","KEYCODE_BACK")

    def focus_pilot():
        x,y,h = wait("rendered release Enter arena button",button_and_frame)
        # The name field is the same height, directly above the button.
        guest.shell("input","tap",str(x),str(round(y-h*1.30)))
        guest.shell("input","keycombination","KEYCODE_CTRL_LEFT","KEYCODE_A")

    expected_signer = "f7e8b9a74e6c0b0d45622ad09506f7dc4426a8ff2cabb2d39daf9d38ba13f299"
    sdk = Path(os.environ.get("ANDROID_HOME") or os.environ["ANDROID_SDK_ROOT"])
    signer = sdk / "build-tools" / "35.0.0" / "apksigner"
    def verify_signer(apk):
        certificate = subprocess.check_output([str(signer),"verify","--print-certs",str(apk)], text=True)
        require(("Signer #1 certificate SHA-256 digest: " + expected_signer) in certificate.splitlines(),
                "APK is not signed by the original CatnMice release certificate")
    verify_signer(release)
    require("Success" in guest.cmd("uninstall", PACKAGE), "QA fixture uninstall failed on ephemeral guest")
    saved_pilot = "Keeper742"
    upgraded = descriptor["versionCode"] > 1
    previous_codes = []
    if upgraded:
        old_commit = "4aae71d200a51f5118290536c4c1bbf7daf24e70"
        old_digest = "e1639be910b0eef4c0cacc56bf539f70004c12b3e9ba7e63b644754167ada3d4"
        old_url = ("https://raw.githubusercontent.com/Sean-Pereksta/Magic/" + old_commit
                   + "/mobile-android/distribution/CatnMice-Launcher.apk")
        with tempfile.TemporaryDirectory() as work:
            old = Path(work) / "CatnMice-1.0.0.apk"
            previous = os.environ.get("CATNMICE_PREVIOUS_RELEASE_APK")
            if previous:
                old = Path(previous)
            else:
                with urllib.request.urlopen(old_url, timeout=30) as original:
                    old.write_bytes(original.read(3_000_000))
            require(hashlib.sha256(old.read_bytes()).hexdigest() == old_digest, "Previous release checksum disagreement")
            verify_signer(old)
            guest.fresh_install(str(old))
        require(guest.version() == 1 and installed_digest() == old_digest, "Could not identify the v1 release")
        previous_codes.append(guest.version())
        guest.find_release_game()
        guest.control("Download Lantern Relay",scroll=True)
        guest.scroll_top()
        guest.control("Installed games only")
        guest.control("Play Lantern Relay",scroll=True)
        guest.assert_game_window("Original signed Lantern Relay")
        focus_pilot()
        guest.shell("input","text",saved_pilot)
        hide_keyboard()
        x,y,_ = wait("v1 release Enter arena button",button_and_frame)
        guest.shell("input","tap",str(x),str(y))
        wait("v1 release saved its pilot and entered play",lambda:button_and_frame() is None)
        guest.shell("input","keyevent","KEYCODE_BACK")
        if descriptor["versionCode"] > 3:
            # Exercise the published 1.1.0 installation before installing this release.
            middle_digest = "51151c5501b0a9aff498e33599a8d980519076123da3fdd9f740d1fa50314309"
            middle_url = ("https://raw.githubusercontent.com/Sean-Pereksta/Magic/"
                          "c9716396ea93e94d6906ba78c26008bc4e88c96b/mobile-android/distribution/CatnMice-Launcher.apk")
            with tempfile.TemporaryDirectory() as work:
                middle = Path(work) / "CatnMice-1.1.0.apk"
                with urllib.request.urlopen(middle_url, timeout=30) as previous_release:
                    middle.write_bytes(previous_release.read(10_000_000))
                require(hashlib.sha256(middle.read_bytes()).hexdigest() == middle_digest, "1.1.0 release checksum disagreement")
                verify_signer(middle)
                require("Success" in guest.cmd("install","-r",str(middle)), "Signed upgrade to 1.1.0 failed")
            require(guest.version() == 3 and installed_digest() == middle_digest, "1.1.0 release installation mismatch")
            previous_codes.append(guest.version())
            guest.main()
            require(guest.control("Installed games only",tap=False).get("checked") == "true",
                    "1.1.0 did not retain the installed-only filter")
            guest.control("Play Lantern Relay",scroll=True,tap=False)
        require("Success" in guest.cmd("install","-r",str(release)), "Signed in-place release upgrade failed")
        guest.main()
        switch = guest.control("Installed games only",tap=False)
        require(switch.get("checked") == "true", "Signed update lost installed-only filter")
    else:
        guest.fresh_install(str(release))
        guest.control("Download Lantern Relay",scroll=True)

    require(guest.version() == descriptor["versionCode"] and installed_digest() == release_digest,
            "Installed APK differs from the distributed release")
    require("DEBUGGABLE" not in guest.shell("dumpsys","package",PACKAGE), "Distributed release allows debugging")
    guest.control("Play Lantern Relay",scroll=True)
    guest.assert_game_window("Distributed Lantern Relay")
    if upgraded:
        # The real signed WebView exposes the restored pilot as the visible form
        # field. Read it where the player sees it without changing focus or saving.
        wait("restored pilot in the signed release", lambda:any(
            n.get("text") == saved_pilot and n.get("class") == "android.widget.EditText" and n.get("package") == PACKAGE
            for n in guest.nodes()), timeout=45)
    x,y,_ = wait("rendered release Enter arena button",button_and_frame)
    guest.shell("input","tap",str(x),str(y))
    wait("release Enter arena overlay dismissed",lambda:button_and_frame() is None)
    def ship_in_arena():
        (w,h),bounds,count = colored_bounds((169,244,227))
        if not bounds or count < 18:
            return False
        left,top,right,bottom = bounds
        return w*.38 < (left+right)/2 < w*.62 and h*.12 < (top+bottom)/2 < h*.72
    wait("rendered active first player in the release arena", ship_in_arena)
    guest.assert_game_window("Distributed Lantern Relay arena")
    # Reopen the game through the launcher after dismissing the entry overlay.
    guest.shell("input","keyevent","KEYCODE_BACK")
    guest.control("Play Lantern Relay",scroll=True)
    guest.assert_game_window("Reopened release game")
    wait("reopened release solo entry form",button_and_frame)
    return {"sha256":release_digest,"versionCode":guest.version(),"debuggable":False,
            "game":"Lantern Relay","fullscreen":True,"enteredArena":True,
            "signedUpgrade":{"from":1,"to":guest.version(),"versions":previous_codes + [guest.version()],
                             "previousSha256":old_digest,"filter":True,
                             "installedGame":True,"pilotSave":True,
                                     "installedOnlyFilter":True} if upgraded else None}


def try_emulated_wifi(host, guest, player, path, port):
    # AVD versions differ in whether parallel emulators share a Wi-Fi network.
    try:
        address = host.wifi_address()
        peer = guest.wifi_address()
        if address == peer:
            return None, {"available":False,"reason":"Wi-Fi interfaces have identical addresses on isolated networks"}
        local = player.js("fetch('probe',{cache:'no-store'}).then(r=>r.text())")
        require(re.fullmatch(r"[0-9a-f]{48}",local), "Unexpected host probe response")
        request = f"GET {path}probe HTTP/1.1\r\nHost: {address}:{port}\r\nConnection: close\r\n\r\n"
        reply = subprocess.run(guest.prefix + ["shell","toybox","nc","-w","3",address,str(port)],
                               input=request.encode("ascii"),capture_output=True,timeout=7)
        response = reply.stdout.replace(b"\r",b"")
        if (response.startswith(b"HTTP/1.1 200 ") and
                response.partition(b"\n\n")[2].strip() == local.encode("ascii")):
            return address, {"available":True,"reason":"Guest reached the same active room through its Wi-Fi address"}
        return None, {"available":False,"reason":"Guest could not validate the host over the advertised Wi-Fi interface"}
    except (RuntimeError, AssertionError, subprocess.TimeoutExpired, OSError) as error:
        return None, {"available":False,"reason":type(error).__name__ + " during guest-to-host Wi-Fi probe"}


def run(args, report):
    with contextlib.ExitStack() as resources:
        host = Android(args.host_serial)
        resources.callback(host.close)
        guest_device = Android(args.guest_serial) if args.guest_serial else None
        if guest_device:
            require(host.cmd("get-serialno") != guest_device.cmd("get-serialno"), "Host and guest must be different devices")
            resources.callback(guest_device.close)
            guest_device.fresh_install(args.base_apk)
        host.fresh_install(args.base_apk)
        base_version = host.version()
        report["host"] = host.shell("getprop", "ro.product.model")
        report["guest"] = guest_device.shell("getprop", "ro.product.model") if guest_device else "Independent desktop Chromium"
        report["transport"] = "LAN" if args.lan else "ADB forwarding"
        host.control("Host & Play")
        host.control("Start host & play", scroll=True)
        player = resources.enter_context(contextlib.closing(host.webview(lambda u: "/r/" in u)))
        player.join(HOST)
        host.assert_game_window("Host & Play")
        room = urlsplit(player.js("location.href"))
        require(bool(re.fullmatch(r"/r/[0-9a-f]{16}/(?:index\.html)?", room.path)), "Unexpected phone room URL")
        path = room.path.split("index.html")[0]
        wifi_address = host.wifi_address() if args.lan else None
        if args.auto_wifi:
            require(guest_device is not None and not args.lan, "Automatic emulator transport requires a second Android device")
            wifi_address, report["emulatorWifiProbe"] = try_emulated_wifi(host,guest_device,player,path,room.port)
        if wifi_address:
            authority = wifi_address + ":" + str(room.port)
            report["transport"] = "LAN"
        else:
            port = host.forward("tcp:" + str(room.port))
            authority = "127.0.0.1:" + (guest_device.reverse(port) if guest_device else port)
        join_url = "http://" + authority + path
        if guest_device:
            guest_device.control("Lobbies")
            guest_device.control("Join with a link", scroll=True)
            field = wait("invitation input",lambda: next((n for n in guest_device.nodes() if n.get("class") == "android.widget.EditText"), None))
            guest_device.tap(field)
            guest_device.enter_field(join_url)
            guest_device.control("Join")
            guest = resources.enter_context(contextlib.closing(guest_device.webview(lambda u: "/r/" in u)))
            def committed():
                url = urlsplit(guest.js("location.href"))
                expected = urlsplit(join_url)
                # /json/list can advertise the next document while the JS context is still about:blank.
                report["guestInvitation"] = {"observedOrigin":url.scheme + "://" + url.netloc,"pathLength":len(url.path),
                    "expectedPathLength":len(expected.path),"pathMatches":url.path == expected.path,
                    "originMatches":(url.scheme,url.netloc)==(expected.scheme,expected.netloc),
                    "ready":guest.js("document.readyState")}
                return url == expected and report["guestInvitation"]["ready"] == "complete"
            wait("committed Android guest room document",committed)
            probe = "fetch('probe',{cache:'no-store'}).then(r=>r.ok?r.text():'')"
            instance = player.js(probe)
            require(re.fullmatch(r"[0-9a-f]{48}",instance) and guest.js(probe) == instance,
                    "The opened Android guest room did not match the host instance")
            report["guestInvitation"]["sameLiveRoom"] = True
        else:
            chrome = args.chrome or shutil.which("google-chrome") or shutil.which("chromium") or shutil.which("chromium-browser")
            require(chrome, "Install Chromium or pass --chrome")
            guest = resources.enter_context(desktop_guest(chrome))
            guest.command("Page.navigate", {"url": join_url})
        guest.join(GUEST)
        if guest_device:
            guest_device.assert_game_window("Joined guest")
        joined = wait("both distinct players in the phone-hosted room", lambda:take_seats(guest))
        seats = {n:p["id"] for n,p in joined.items()}
        require(len(set(seats.values())) == 2, "Host and guest share one seat")
        movement(player, guest, HOST, "foreground host")
        movement(guest, player, GUEST, "foreground guest")
        report["foreground"] = "both clients moved and the other client observed movement"
        require("isForeground=true" in host.shell("dumpsys","activity","services", PACKAGE + "/.HostService"),
                "HostService is not running in foreground")
        notification = host.shell("dumpsys","notification","--noredact")
        require("catnmice_host" in notification and "Stop Server" in notification, "Hosting notification/action missing")
        host.shell("am","start","-W","-a","android.settings.SETTINGS")
        activities = host.shell("dumpsys","activity","activities")
        require(re.search(r"(?:mResumedActivity|topResumedActivity|ResumedActivity).*com\.android\.settings",activities),
                "Settings did not take foreground")
        report["anotherApp"] = continuity(guest, seats, 10, "background")
        host.shell("input","keyevent","KEYCODE_SLEEP")
        wait("confirmed screen sleep", host.is_asleep)
        report["screenOff"] = continuity(guest, seats, args.lock_seconds, "screen off")
        require(host.is_asleep(), "Host screen unexpectedly woke up")
        host.shell("input","keyevent","KEYCODE_WAKEUP")
        host.shell("wm","dismiss-keyguard")
        host.shell("input","keyevent","KEYCODE_BACK")
        wait("host game visible again", lambda: player.js("!document.hidden"))
        host.assert_game_window("Resumed host")
        movement(player, guest, HOST, "resumed host")
        require({n:p["id"] for n,p in take_seats(guest).items()} == seats, "Resume changed seats")
        if os.environ.get("CATNMICE_TEST_CLOUDFLARE") == "1":
            from cloudflare_probe import run_if_enabled
            report["cloudflare"] = run_if_enabled(host,room.port,path)
        host.notification_stop()
        def stopped():
            service = host.shell("dumpsys","activity","services",PACKAGE + "/.HostService")
            if re.search(r"ServiceRecord\{[^}]+\.HostService", service):
                return False
            try:
                return bool(guest.js("fetch('probe',{cache:'no-store'}).then(()=>false).catch(()=>true)"))
            except (OSError, ValueError):
                return False
        wait("Stop Server removing the foreground service and closing the guest endpoint", stopped)
        report["stop"] = "notification stopped service and guest endpoint"
        host.shell("input","keyevent","KEYCODE_BACK")
        host.main()
        host.control("Library")
        host.control("Installed games only")
        host.control("Play Lantern Relay",scroll=True)
        pilot_origin = "https://lantern-relay.games.catnmice.invalid"
        def pilot_page(u):
            url = urlsplit(u)
            return (url.scheme + "://" + url.netloc) == pilot_origin
        with contextlib.closing(host.webview(pilot_page)) as solo:
            solo.join(SAVE)
            require(solo.js("location.origin") == pilot_origin and solo.js("localStorage.getItem('orbit-pilot')") == SAVE,
                    "Game save was not written on the installed game's production origin")
        host.shell("input","keyevent","KEYCODE_BACK")
        host.return_to_library()
        host.control("Play Lantern Relay",scroll=True)
        with contextlib.closing(host.webview(pilot_page)) as reopened:
            wait("saved pilot restored before upgrading",lambda:reopened.js(
                "document.readyState === 'complete' && document.querySelector('#mode')?.textContent === 'SOLO FLIGHT' && "
                "document.querySelector('#name')?.value === " + json.dumps(SAVE)))
            require(reopened.js("location.origin") == pilot_origin and reopened.js("localStorage.getItem('orbit-pilot')") == SAVE,
                    "Existing game did not restore its save before APK replacement")
        report["preUpgradeSave"] = {"origin":pilot_origin,"reopened":True}
        host.shell("input","keyevent","KEYCODE_BACK")
        host.return_to_library()
        pack_before = host.pack_digest()
        setting = "shared_prefs/launcher.xml"
        require(re.search(r'name="installedOnly"\s+value="true"',host.cmd("exec-out","run-as",PACKAGE,"cat",setting)), "Filter setting not persisted")
        require("Success" in host.cmd("install","-r","-t",args.update_apk), "Android rejected signed in-place update")
        new_version = host.version()
        require(new_version > base_version, "Update APK must have a higher versionCode")
        require(host.pack_digest() == pack_before, "Installed game pointer or content changed across launcher upgrade")
        host.main()
        switch = host.control("Installed games only", tap=False)
        require(switch.get("checked") == "true", "User's library filter did not survive update")
        host.control("Play Lantern Relay",scroll=True)
        with contextlib.closing(host.webview(pilot_page)) as solo:
            wait("upgraded installed game initialized its save",lambda:solo.js(
                "document.readyState === 'complete' && document.querySelector('#mode')?.textContent === 'SOLO FLIGHT'"))
            require(solo.js("location.origin") == pilot_origin and solo.js("localStorage.getItem('orbit-pilot')") == SAVE,
                    "Launcher upgrade did not retain the installed game's localStorage value")
            require(solo.js("document.getElementById('name').value") == SAVE, "Game did not restore its pilot save")
            host.assert_game_window("Upgraded installed game")
            # Trigger the HTML5 custom-view path as a user-initiated request, then send a real Android Back.
            solo.js("document.documentElement.requestFullscreen()",user_gesture=True)
            wait("HTML5 fullscreen entered",lambda:solo.js("!!document.fullscreenElement"))
            host.assert_game_window("HTML5 fullscreen")
            host.shell("input","keyevent","KEYCODE_BACK")
            wait("HTML5 fullscreen exited",lambda:solo.js("!document.fullscreenElement"))
            host.assert_game_window("Game restored after exiting HTML5 fullscreen")
        report["update"] = {"from":base_version,"to":new_version,"packSha256":pack_before,"gameSave":True,"filter":True}
        report["html5Fullscreen"] = "entered and exited inside Launcher GameActivity"
        report["hostingAndUpgradePassed"] = True
        host.return_to_library()
        host.control("Installed games only")
        fullscreen_library(host,args.update_apk,report)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-apk",required=True)
    parser.add_argument("--update-apk",required=True)
    parser.add_argument("--host-serial")
    parser.add_argument("--guest-serial")
    parser.add_argument("--lan",action="store_true",help="Join via host Wi-Fi IPv4 instead of ADB forwarding")
    parser.add_argument("--auto-wifi",action="store_true",help=argparse.SUPPRESS)
    parser.add_argument("--chrome",help="Path to Chromium executable (desktop guest mode)")
    parser.add_argument("--ephemeral-release-apk",help=argparse.SUPPRESS)
    parser.add_argument("--signed-release-only",action="store_true",help=argparse.SUPPRESS)
    parser.add_argument("--lock-seconds",type=int,default=40)
    parser.add_argument("--report",type=Path,default=Path("mobile-acceptance.json"))
    args = parser.parse_args()
    require(args.lock_seconds >= 10, "A screen-off test requires at least ten seconds")
    report = {"passed":False}
    failures = []
    try:
        if args.signed_release_only:
            require(args.ephemeral_release_apk and args.guest_serial
                    and args.guest_serial == os.environ.get("CATNMICE_EPHEMERAL_GUEST")
                    and re.fullmatch(r"emulator-\d+",args.guest_serial),
                    "A dedicated empty emulator is required for signed-release verification")
            guest = Android(args.guest_serial)
            require("1" in (guest.shell("getprop","ro.kernel.qemu"),guest.shell("getprop","ro.boot.qemu")),
                    "Release test requires an emulator")
            guest.fresh_install(args.base_apk)
        else:
            run(args, report)
    except Exception as error:
        failures.append(str(error))
        for role,serial in (("host",args.host_serial),("guest",args.guest_serial)):
            if role == "guest" and not serial:
                continue
            try:
                report[role + "Diagnostics"] = Android(serial).diagnostics(args.report.with_suffix("." + role + ".png"))
            except Exception as diagnostic_error:
                report[role + "DiagnosticsError"] = str(diagnostic_error)[:500]
    # Exercise the published binaries even when a separate debug catalog case fails.
    if args.ephemeral_release_apk and (args.signed_release_only or os.environ.get("CATNMICE_SEPARATE_RELEASE_CHECK") != "1"):
        guest = Android(args.guest_serial)
        try:
            report["distributedRelease"] = distributed_release_smoke(guest,args)
        except Exception as error:
            report["distributedRelease"] = {"passed":False,"error":str(error)}
            failures.append("Signed release: " + str(error))
            try:
                report["releaseDiagnostics"] = guest.diagnostics(args.report.with_suffix(".release.png"))
            except Exception as diagnostic_error:
                report["releaseDiagnosticsError"] = str(diagnostic_error)
    report["passed"] = not failures
    if failures:
        report["error"] = " | ".join(failures)
    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.report.write_text(json.dumps(report,indent=2),encoding="utf-8")
    print(json.dumps(report,indent=2),flush=True)
    if failures:
        raise SystemExit(1)


if __name__ == "__main__":
    main()



