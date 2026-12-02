"""Combine mobile game builders' records and select locally included packs."""
import argparse
import json
from pathlib import Path

SMALL_PACK = 256 * 1024
ORIGINALS = {"lantern-relay", "spelltower", "balatlesolo", "cardrealms", "orbitbloom"}


def read_games(path):
    return json.loads(path.read_text(encoding="utf-8-sig"))["games"]


def write_json(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base", type=Path, required=True, help="Catalog produced by build_catalog.py")
    parser.add_argument("--add", type=Path, nargs="+", required=True)
    parser.add_argument("--built", type=Path, help="Verified production pack records from the pack build")
    parser.add_argument("--distribution", type=Path, default=Path(__file__).resolve().parents[1] / "distribution")
    args = parser.parse_args()
    games = {}
    for file in [args.base, *args.add]:
        for row in read_games(file):
            game_id = row["id"]
            if game_id in games:
                raise ValueError(f"Duplicate game ID {game_id!r} in {file}")
            games[game_id] = row
    if args.built:
        for row in read_games(args.built):
            game = games[row["id"]]
            if (game["entry"], game["version"], game["url"]) != (row["entry"], row["version"], row["url"]):
                raise ValueError(f"Wrong edition in pack build for {row['id']}")
            game.update(bytes=row["bytes"], sha256=row["sha256"])
    included = []
    for game_id, row in games.items():
        archive = args.distribution / "packs" / (game_id + ".zip")
        if "bytes" not in row:
            row["bytes"] = archive.stat().st_size
        if game_id in ORIGINALS or (archive.is_file() and row["bytes"] <= SMALL_PACK):
            included.append(game_id)
    if not ORIGINALS.issubset(included):
        raise ValueError("Missing a previously bundled game")
    write_json(args.distribution / "catalog.json", {"games": list(games.values())})
    write_json(args.distribution / "bundled-packs.json", {"ids": included})


if __name__ == "__main__":
    main()

