"""Build the always-resident copies used while full armor sheets decode."""
import hashlib
import json
from pathlib import Path

from PIL import Image


root = Path(__file__).resolve().parents[1] / "assets" / "visual"
path = root / "march" / "manifest.json"
manifest = json.loads(path.read_text(encoding="utf8"))
sheets = [s for s in manifest["atlases"] if s["upgrade"]]
cell = 24
across = 3
width, height = 34 * cell, 5 * cell
packed = Image.new("RGBA", (across * width, ((len(sheets) + across - 1) // across) * height))
for i, sheet in enumerate(sheets):
    source = root / sheet["file"]
    if hashlib.sha256(source.read_bytes()).hexdigest() != sheet["sha256"]:
        raise ValueError(f"Update the registered checksum for {source}")
    with Image.open(source) as image:
        if image.size != (sheet["width"], sheet["height"]):
            raise ValueError(f"Wrong dimensions for {source}")
        # BOX samples disjoint source rectangles, preserving transparent gutters.
        small = image.convert("RGBA").resize((width, height), Image.Resampling.BOX)
        packed.paste(small, ((i % across) * width, (i // across) * height))

target = root / "march" / "armor-compact.webp"
packed.save(target, quality=60, method=4)
manifest["compact"] = {
    "file": "march/" + target.name,
    "cell": cell,
    "across": across,
    "ids": [s["id"] for s in sheets],
    "sha256": hashlib.sha256(target.read_bytes()).hexdigest(),
}
path.write_bytes((json.dumps(manifest, separators=(",", ":")) + "\n").encode("utf8"))
print(f"{len(sheets)} compact sheets, {target.stat().st_size:,} bytes")
