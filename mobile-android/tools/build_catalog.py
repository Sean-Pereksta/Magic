"""Build the launcher's embedded catalog and its HTTPS update feed from checkout content."""

import argparse
import hashlib
import io
import json
from pathlib import Path
import zipfile

MOBILE = Path(__file__).resolve().parent.parent
ASSETS = MOBILE / "app/src/main/assets"
DISTRIBUTION = MOBILE / "distribution"
FEED = ("https://raw.githubusercontent.com/Sean-Pereksta/Magic/"
        "codex/catnmice-android-v1-package/mobile-android/distribution")

# Each file list covers the mobile single-player/local edition, including its artwork.
GAMES = [
    {
        "id": "lantern-relay", "title": "Lantern Relay",
        "description": "Fly through a starfield and gather lantern blooms in 90-second rounds. Play solo or start a private phone-hosted room.",
        "version": 3, "entry": "index.html", "host": True,
        "files": ["index.html", "orbit.css", "orbit.js"],
    }, {
        "id": "spelltower", "title": "Spell Tower",
        "description": "Defend the glade with spell combinations in a solo run or pass the phone for hot-seat co-op.",
        "version": 1, "entry": "game/spelltower.html", "host": False,
        "files": ["game/spelltower.html", "game/spelltower/app.mjs", "game/spelltower/engine.mjs",
                  "game/spelltower/art.mjs", "game/spelltower/effects.mjs", "game/spelltower/session.mjs",
                  "game/spelltower/network.mjs", "game/spelltower/style.css", "game/spelltower/assets/glade.svg"],
    }, {
        "id": "balatlesolo", "title": "Felt & Fortune",
        "description": "Build a poker deck, discover Jesters and spend your winnings between boss blinds at the solo table.",
        "version": 1, "entry": "game/balatlesolo.html", "host": False,
        "files": ["game/balatlesolo.html", "game/balatle/core.js", "game/balatle/table.js", "game/balatle/table.css"],
    }, {
        "id": "cardrealms", "title": "Orbital Rivals",
        "description": "Draft a star fleet for solo battles, a gauntlet or two-player hot-seat duels.",
        "version": 1, "entry": "game/cardrealms.html", "host": False,
        "files": ["game/cardrealms.html", "game/cardrealms/cards.css", "game/cardrealms/card-art.js",
                  "game/cardrealms/card-ui.js", "game/cardrealms/board-layout.js",
                  "game/cardrealms/assets/orbital-rivals-card-atlas.webp"],
    }, {
        "id": "orbitbloom", "title": "Orbit Bloom",
        "description": "Raise celestial flowers through ten greenhouses, or join a four-player shift through CatnMice Live Lobbies.",
        "version": 1, "entry": "index.html", "host": False,
        "files": ["index.html", "app.mjs", "atmosphere.mjs", "effects.mjs", "gardeners.mjs",
                  "guide.mjs", "interior.mjs", "levels.mjs", "network.mjs", "painted-floor.mjs",
                  "painted-world.mjs", "pixel-art.mjs", "render.mjs", "sim.mjs", "station-icons.mjs",
                  "style.css", "sunlight.mjs", "assets/celestial-blooms.webp", "assets/gardeners-painted.webp",
                  "assets/interior-materials.webp", "assets/interior-tiles.webp", "assets/painted-floors.webp",
                  "assets/painted-plants.webp", "assets/painted-skies.webp", "assets/painted-stations.webp"],
    }
]


def build_pack(game, source, truth):
    root = {"lantern-relay": MOBILE / "host-game", "orbitbloom": truth / "games/orbit-bloom"}.get(game["id"], source)
    files = [*game["files"], "hub/play-signal.mjs"] if root == source else game["files"]
    stream = io.BytesIO()
    with zipfile.ZipFile(stream, "w") as archive:
        for name in sorted(files):
            data = (root / name).read_bytes()
            if name == "game/spelltower/app.mjs":
                # The launcher origin is isolated per game. Mark this offline edition
                # so the in-game menu can correctly direct multiplayer to the launcher.
                old = (b"const isPack = location.pathname.includes('/packs/') || location.hostname === '127.0.0.1' || "
                       b"location.hostname === 'localhost' && params.get('offline') === '1';")
                if data.count(old) != 1:
                    raise ValueError("Spell Tower pack detection changed; review its offline menu.")
                data = data.replace(old, b"const isPack = true;")
                online_menu = (b"  if (isPack) { $('menu-message').textContent = 'Return to the launcher and choose Online on Spell Tower. "
                               b"Your local run stays saved here.'; toast('Choose Online on Spell Tower in the launcher.'); }\n"
                               b"  else location.assign(lobbyURL.href);")
                if data.count(online_menu) != 1:
                    raise ValueError("Spell Tower online handoff changed; review its multiplayer menu.")
                data = data.replace(online_menu, b"  location.assign(lobbyURL.href);")
            if game["id"] == "orbitbloom" and name == "app.mjs":
                old = b"$('live').addEventListener('click', () => { show('directory'); void refreshRooms(); });"
                if data.count(old) != 1:
                    raise ValueError("Orbit Bloom lobby handoff changed; review its multiplayer menu.")
                data = data.replace(old, b"$('live').addEventListener('click', () => "
                                    b"location.assign('https://www.catnmice.com/lobby/lobby.html#live-lobbies/orbitbloom'));")
            info = zipfile.ZipInfo(name, date_time=(2026, 1, 1, 0, 0, 0))
            info.create_system = 3
            info.external_attr = 0o100644 << 16
            archive.writestr(info, data)
    return stream.getvalue()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, default=MOBILE.parent,
                        help="Magic checkout containing the game/ and hub/ directories")
    parser.add_argument("--truth", type=Path, default=MOBILE.parent.parent / "Truth",
                        help="Truth checkout containing games/orbit-bloom (v1 uses commit 5f76c6a3f5231b2d5b719680cb3c6f87c1cb0dbe)")
    args = parser.parse_args()
    games = []
    for game in GAMES:
        content = build_pack(game, args.source, args.truth)
        record = {key: value for key, value in game.items() if key != "files"}
        name = game["id"] + ".zip"
        for directory in (ASSETS, DISTRIBUTION):
            (directory / "packs").mkdir(parents=True, exist_ok=True)
            (directory / "packs" / name).write_bytes(content)
        record.update(sha256=hashlib.sha256(content).hexdigest(), url=f"{FEED}/packs/{name}")
        games.append(record)
        print(f"{name}: {len(content):,} bytes")
    catalog = (json.dumps({"games": games}, indent=2, ensure_ascii=False) + "\n").encode("utf-8")
    for directory in (ASSETS, DISTRIBUTION):
        (directory / "catalog.json").write_bytes(catalog)


if __name__ == "__main__":
    main()
