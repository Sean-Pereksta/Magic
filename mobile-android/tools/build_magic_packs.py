"""Build Android-compatible local-game archives from the CatnMice desktop release content.

The desktop pack publisher already resolves and vendors game dependencies. Supply its
content directory (with catalog.json and packs/) or use --magic for supplemental
games from a Magic checkout. The first five mobile packs are built by build_catalog.py.
"""
import argparse
import hashlib
import json
import re
from pathlib import Path
from zipfile import ZipFile, ZipInfo, ZIP_DEFLATED

ROOT = Path(__file__).resolve().parents[1]
FEED = "https://raw.githubusercontent.com/Sean-Pereksta/Magic/codex/catnmice-android-v1-package/mobile-android/distribution"
# Each title was selected after checking its own controls and local entry point.
MOBILE_GAMES = {
    "circuitbound": ("Circuitbound", "Explore the foundry, gather resources and assemble machines using the on-screen controls."),
    "basketball2": ("Basketball 2", "Use the on-screen basketball controls in landscape."),
    "bramblebound": ("Bramblebound", "Tap expedition choices, equipment and battles. Journeys save on this device."),
    "deepsea": ("Deep Sea", "Steer, sprint and chomp with touch controls as your fish grows."),
    "dwarfworld": ("DwarfWorld", "Use the touch controls to manage your fortress and its dwarves."),
    "flag": ("Flag Capture: Riftbound", "Use touch controls to contest the flags."),
    "gateguard": ("The Last Five", "Tap to command five defenders through an endless tactical last stand."),
    "hearthmouse": ("Hearthmouse", "Use the touch controls to forage for your family and evade the cat."),
    "ironfield": ("IRONFIELD", "Tap and drag to deploy troops and command formations."),
    "matchwars": ("Match Wars", "Tap the board to match elements and command your party."),
    "microwars4": ("Micro Wars Nexus", "Tap to move your hero, defend your base and select upgrades."),
    "mobamania": ("MOBA Mania", "Move with the joystick and tap abilities in solo MOBA battles."),
    "mountain": ("Mountain Blade", "Use the touch controls to command troops on a medieval battlefield."),
    "spacetyrants": ("Space Tyrants: Galactic Mandate", "Tap planets, fleets and imperial commands."),
    "splinters": ("Splinters", "Tap to flip cards, hold to take them and assemble sets at the table."),
    "swarm": ("Swarm Wars", "Tap to command armies across the battlefield."),
    "cat": ("Cat & Mouse", "Use the on-screen controls to gather cheese and build defenses."),
    "trashtactics": ("Trash Tactics", "Tap units, upgrades and buildings in a solo skirmish."),
    "apestogetherstrong": ("Apes Together Strong", "Play with the on-screen movement and action controls."),
}

# Reuse the published ZIPs when the Android edition needs no different assets.
# Values are GitHub release-asset SHA-256 digests, not source-tree digests.
PUBLISHED_TAG = 'catnmice-hub-68-4b9cb565'
PUBLISHED = {
    'apestogetherstrong': ('game/apes-together-strong.html', '11ab4aad3c40e63eebdb2ef40135397aeca394352daae5e043a1b3f1726b4f93', 72428341),
    'basketball2': ('game/basketball2/index.html', '4d6fb5a50fd88ccb674e1d2d5f6a3097837f35d979ee69f17730cd64bc02aa17', 3210876),
    'bramblebound': ('game/bramblebound/index.html', '932994f5b41539b00358d21f546223d97aa45781156cbcaa3eb5b170570ebf56', 806081),
    'circuitbound': ('game/circuitbound.html', 'ffa037b964f99e7ef7ca79006a425b062bab799c518f8503c20bf231b0e9f866', 6114318),
    'dwarfworld': ('game/DwarfWorld.html', '6f3e986f2c616d7f35ac8bce7a22796d087af402923cfd36983d0c9e2fd4adc9', 1834321),
    'flag': ('game/Flag.html', 'b77ea6e26eb1ac743e69b3fcc9238b16c17512d8bbc8195bb1435ee35944ec8c', 2758569),
    'gateguard': ('game/gateguard.html', '2781b0c14caa6308fd835742f15ad3cbe8fa697d8ac208abd6f058e79c95844d', 10958635),
    'hearthmouse': ('index.html', '4bb5508fa7c9a6356a766d4e7b885026ce5701c8449aa6a03c8a55bdb606dfbe', 3715715),
    'ironfield': ('game/ironfield/IRONFIELD.html', 'ae3a874301797557f80d559eea9d3d8316271b8ab06ebfbe6bc4f6a77fc7b560', 289931),
    'matchwars': ('game/matchwars.html', '35c3baff53f8c8f8bcbd34cb24a8505903f07508a666e1da3644b9e4a8345dc8', 7865440),
    'mobamania': ('index.html', '337686a250fd90d6d15cba259784d62681020a66f644f7a914cc7ca96d2580d3', 80695),
    'spacetyrants': ('game/space-tyrants.html', '09293b7af882c49ccd3d671823300971848dddba0cd95e19dc7106ab38c0eb52', 387323),
    'splinters': ('game/Splinters.html', '336445d8aa20419a56633c9b5198597eadb87c84014c20c3af6c30715d1254c4', 260391),
}

CHECKOUT_GAMES = {
    "warspan": ("Warspan", "Tap to forage, recruit and battle in local turn-based hot-seat matches.", "game/Warspan.html", []),
    "chesswarlordsolo": ("Faction Chess: Vastboard Warlords", "Tap pieces and destinations in a solo match.", "game/chess_warlord_solo.html", []),
    "arcanewilds": ("Arcane Wilds", "Explore and cast spells with on-screen movement and spell controls.", "game/arcane-wilds.html", ["game/arcane-wilds"]),
    "receiverwindowqb": ("Receiver Window QB", "Read the defense and aim throws with the split touch controls.", "game/receiver-window-qb.html", ["game/receiver-window-qb"]),
    "jesusjumper": ("Jesus Run", "Use the touch controls to move and jump through platforming stages.", "game/jesus/index.html", ["game/jesus"]),
}

# None of the desktop server binaries, launch scripts, or Node-only modules are
# used by these browser clients. Preserve actual vendored browser dependencies.
IGNORED_DIRS = {"hub-runtime", "manager", "notices", "server", "hosting", "node_modules", "tests", ".git", "__pycache__"}
SKIP_SUFFIXES = {".exe", ".bat", ".cmd", ".ps1", ".dll", ".zip", ".map", ".md"}
TEST_NAME = re.compile(r"(?:^|\.)(?:spec|test)\.[cm]?js$")
PLAY_SIGNAL = re.compile(rb'<script\b[^>]*\bsrc=["\']/hub/play-signal\.mjs["\'][^>]*>\s*</script>', re.I)


def portable_file(path):
    return (not any(part in IGNORED_DIRS for part in path.parts) and
            path.suffix.lower() not in SKIP_SUFFIXES and
            not TEST_NAME.search(path.name) and path.name not in {"package-lock.json", "package.json", "hub-pack.json"})


def write_pack(root, files, game_id, entry, title, description, output):
    archive = output / "packs" / (game_id + ".zip")
    archive.parent.mkdir(parents=True, exist_ok=True)
    if not (root / entry).is_file():
        raise FileNotFoundError(entry)
    with ZipFile(archive, "w", compression=ZIP_DEFLATED, compresslevel=6) as pack:
        for filename in sorted(set(files)):
            relative = filename.relative_to(root)
            if not portable_file(relative):
                continue
            data = filename.read_bytes()
            if filename.suffix.lower() in {".htm", ".html"}:
                # The site's analytics import is independent of game sessions,
                # and its external origin is unavailable to installed games.
                data = PLAY_SIGNAL.sub(b"", data)
            info = ZipInfo(relative.as_posix(), (2026, 1, 1, 0, 0, 0))
            info.create_system = 3
            info.external_attr = 0o100644 << 16
            pack.writestr(info, data, compress_type=ZIP_DEFLATED, compresslevel=6)
    with ZipFile(archive) as pack:
        if entry not in pack.namelist() or pack.testzip() is not None:
            raise ValueError(f"Invalid archive for {game_id}")
    return dict(id=game_id, title=title, description=description, version=1, entry=entry,
                host=False, sha256=hashlib.sha256(archive.read_bytes()).hexdigest(), bytes=archive.stat().st_size,
                url=f"{FEED}/packs/{archive.name}")


def build(content, magic, selected, output):
    games = {g["id"]:g for g in json.loads((content / "catalog.json").read_text(encoding="utf-8-sig"))["games"]}
    records = []
    for game_id, (title, description) in MOBILE_GAMES.items():
        if selected and game_id not in selected:
            continue
        if game_id in PUBLISHED:
            entry, digest, size = PUBLISHED[game_id]
            records.append(dict(id=game_id, title=title, description=description, version=1,
                                entry=entry, host=False, sha256=digest, bytes=size,
                                url=f"https://github.com/Sean-Pereksta/Magic/releases/download/{PUBLISHED_TAG}/{game_id}.zip"))
            continue
        metadata = games[game_id]["offline"]
        if metadata["type"] != "static":
            raise ValueError(f"No static desktop pack for {game_id}")
        base = content / metadata["root"]
        files = [p for p in base.rglob("*") if p.is_file()]
        records.append(write_pack(base, files, game_id, metadata["entry"], title, description, output))
    if magic:
        for game_id, (title, description, entry, directories) in CHECKOUT_GAMES.items():
            if selected and game_id not in selected:
                continue
            files = [magic / entry]
            for directory in directories:
                files.extend(p for p in (magic / directory).rglob("*") if p.is_file())
            records.append(write_pack(magic, files, game_id, entry, title, description, output))
    return records


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--content", required=True, type=Path)
    parser.add_argument("--magic", type=Path)
    parser.add_argument("--only", nargs="*")
    parser.add_argument("--output", type=Path, default=ROOT / "distribution")
    parser.add_argument("--fragment", type=Path, default=ROOT.parent / "magic-added.json")
    args = parser.parse_args()
    catalog = build(args.content, args.magic, args.only, args.output)
    args.fragment.write_text(json.dumps({"games": catalog}, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(f"{len(catalog)} additional packs")
