"""Build offline mobile editions from the checked-out Truth games."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import io
import json
from pathlib import Path, PurePosixPath
import re
import zipfile

PROJECT = Path(__file__).resolve().parents[1]
RELEASE = "https://raw.githubusercontent.com/Sean-Pereksta/Magic/codex/catnmice-android-v1-package/mobile-android/distribution/packs"
GAMES = {
    "academy-standards": ("academystandards", "Academy Standards", "Command students and capture banners in a tactical contest between ten houses. An external mouse and keyboard are required."),
    "acorn-rally": ("acornrally", "Acorn Rally", "Drift through woodland kart races, time trials and cups. Touch steering or controller."),
    "bannerlands": ("bannerlands", "Bannerlands: The War of Crowns", "Command armies and capture land in real-time battles. Tap to select and order units."),
    "cinder-relay": ("cinderrelay", "Cinder Relay", "Explore a labyrinth, collect guns and battle bosses. Touch twin sticks or connect a controller."),
    "critter-atlas": ("critteratlas", "Critter Atlas", "Explore regions, collect creatures and fight in local arenas with tap controls."),
    "last-signal": ("lastsignal", "Last Signal", "Fight to survive a wilderness arena against bots. Touch movement, aiming and combat controls."),
    "monster-mall-expanded": ("monstermallexpanded", "Monster Mall: Expanded Edition", "Survive five difficulty levels in a deserted shopping mall. Touch or controller."),
    "operation-whiskerfall": ("operationwhiskerfall", "Operation Whiskerfall", "Explore animal kingdoms and liberate towns in this action adventure. Connect a controller or a keyboard and mouse."),
    "pacman": ("pacmanblackout", "Pac-Man: Blackout", "Build a base, train units and fight through fog of war. Tap the battlefield to issue orders."),
    "pirates": ("pirates", "Pirates: Crown of the Tides", "Sail, trade and board rival ships on the open sea."),
    "war-of-the-gold-houses": ("warofthegoldhouses", "War of the Gold Houses", "Lead a house through a planetary war. Tap map regions, assemble fleets and resolve battles.")
}

# Component ZIPs from the CatnMice Hub release are playable directly from their
# HTML entry points. The desktop server binaries in Acorn Rally are inert on Android.
COMPONENT_RELEASE = "https://github.com/Sean-Pereksta/Magic/releases/download/catnmice-hub-68-4b9cb565/"
COMPONENTS = {
    "academy-standards": ("006875495a58e19b74b3e40882be489aa377fc055dcb7334b4b850c66f6728c3", 108401480),
    "acorn-rally": ("9f78723813a9e0dfefce0c7fc4168f49581cd48beb1e4e7ec0dee7eba33a818b", 87698374),
    "monster-mall-expanded": ("37d5b5491a136f08752e0398511e9d3c93a52b4e028df9a8e909899b06ca392d", 17695005),
    "pacman": ("7d7ae0152d38d194ab748a51d16efd37cfb323e7e55e39033c54788b6ec94683", 10820410),
    "pirates": ("9d280162337ac7c3a6e2176193893f163368e9e248029d4c274e4b2b84d0c4d2", 3096349)
}

def published_game(game):
    game_id, title, description = GAMES[game]
    digest, size = COMPONENTS[game]
    return dict(id=game_id, title=title, description=description, version=1,
                entry="index.html", host=False, sha256=digest, bytes=size, url=COMPONENT_RELEASE + game_id + ".zip")

def runtime_file(game, name):
    p = PurePosixPath(name)
    top = p.parts[0]
    if top.startswith(".") or p.name.startswith(".") or "test" in p.name and p.suffix in (".js", ".mjs"):
        return False
    if game == "last-signal":
        return top == "browser-assets" or name.startswith("source/Mobile/") or name in ("index.html", "web.mjs", "web.css")
    if game == "monster-mall-expanded":
        return name == "index.html" or top.lower() == "credits"
    if top.lower() in {"tools", "tests", "server", "source", "docs", "documentation", "manager", "previews"}:
        return False
    if game == "acorn-rally" and p.suffix in {".zip", ".bin"}:
        return False
    if p.suffix.lower() in {".cjs", ".md", ".ps1", ".zip", ".cmd", ".ico", ".exe", ".sh", ".py"}:
        return p.suffix == ".ico"
    if p.suffix == ".txt":
        return "license" in name.lower() or "notice" in name.lower()
    return p.name not in {"package.json", "download.html", "art-gallery.html"}

def content_for(source, game, name):
    data = (source / name).read_bytes()
    if name == "index.html":
        # The desktop hub's usage signals and managed-server buttons are optional online integrations.
        text = data.decode("utf-8-sig")
        text = re.sub(r'<script\b[^>]*\bsrc\s*=\s*["\'][^"\']*(?:hub/play-signal\.mjs|shared/managed-servers\.js)[^"\']*["\'][^>]*>\s*</script>', "", text, flags=re.I)
        if game == "last-signal":
            text = text.replace('href="./source/Mobile/?mode=solo"', 'href="./source/Mobile/index.html?mode=solo"')
            text = re.sub(r'https://catnmice.com/shared/managed-servers.html\?game=lastsignal(?:&amp;live=1)?', 'https://www.catnmice.com/lobby/lobby.html#live-lobbies/lastsignal', text)
        data = text.encode("utf-8")
    if game == "last-signal" and name == "source/Mobile/app.js":
        original = b'const soloMode = !validKey && new URLSearchParams(location.search).get("mode") === "solo";'
        if data.count(original) != 1:
            raise ValueError("Review the Last Signal offline entry before packing")
        data = data.replace(original, b"const soloMode = !validKey;")
    if name.endswith(".png") and game in {"academy-standards", "bannerlands", "operation-whiskerfall"} and len(data) >= 128 * 1024:
        # Retain dimensions and alpha silhouettes for coordinates used by sprite-sheet renderers.
        # A palette PNG keeps its original asset URL and format on every WebView.
        from PIL import Image
        with Image.open(io.BytesIO(data)) as source_img:
            image = source_img.convert("RGBA")
            indexed = image.quantize(colors=256, method=Image.Quantize.FASTOCTREE, dither=Image.Dither.FLOYDSTEINBERG)
            out = io.BytesIO()
            indexed.save(out, format="PNG", compress_level=6)
            compact = out.getvalue()
            if len(compact) < len(data):
                data = compact
    return name, data

def build_pack(game, root, dest):
    game_id, title, description = GAMES[game]
    source = root / "games" / game
    paths = sorted(p.relative_to(source).as_posix() for p in source.rglob("*") if p.is_file() and runtime_file(game, p.relative_to(source).as_posix()))
    if "index.html" not in paths:
        raise ValueError("Missing index: " + str(source))
    pack = dest / (game_id + ".zip")
    pack.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(pack, "w") as archive, ThreadPoolExecutor(max_workers=4) as workers:
        for name, data in workers.map(lambda n: content_for(source, game, n), paths):
            file = zipfile.ZipInfo(name, (2026, 1, 1, 0, 0, 0))
            file.create_system = 3
            file.external_attr = 0o100644 << 16
            archive.writestr(file, data, compress_type=zipfile.ZIP_DEFLATED, compresslevel=6)
    size = pack.stat().st_size
    if size > 95 * 1024 * 1024:
        raise ValueError(f"{pack.name} exceeds the release file limit ({size:,} bytes)")
    print(f"{title}: {size:,} bytes, {len(paths)} files", flush=True)
    entry = "source/Mobile/index.html" if game == "last-signal" else "index.html"
    return dict(id=game_id, title=title, description=description, version=1, entry=entry,
                host=False, sha256=hashlib.sha256(pack.read_bytes()).hexdigest(), bytes=size, url=RELEASE + "/" + pack.name)

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--truth", type=Path, required=True)
    parser.add_argument("--out", type=Path, default=PROJECT / "distribution/packs")
    parser.add_argument("--fragment", type=Path, default=PROJECT.parent / "truth-added.json")
    parser.add_argument("--games", nargs="+", choices=GAMES, default=list(GAMES))
    args = parser.parse_args()
    rows = [published_game(game) if game in COMPONENTS else build_pack(game, args.truth, args.out)
            for game in args.games]
    args.fragment.write_text(json.dumps({"games": rows}, indent=2) + "\n", encoding="utf-8")
if __name__ == "__main__":
    main()

