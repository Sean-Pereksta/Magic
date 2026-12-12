"""Rebuild the browser download consumed by the Magic desktop pack builder."""
import re
from pathlib import Path
from zipfile import ZipFile, ZipInfo, ZIP_DEFLATED

root = Path(__file__).resolve().parent
files = {'index.html', 'README.txt', 'audio/meow.mp3', 'audio/README.txt'}
files.update(p.name for p in root.glob('*.css'))
files.update(p.name for p in root.glob('*.mjs')
             if not p.name.endswith(('.test.mjs', '.bench.mjs', '-runtime-fixture.mjs')))
with ZipFile(root / 'Hearthmouse-Browser.zip', 'w') as archive:
    for name in sorted(files):
        data = (root / name).read_bytes()
        if name == 'index.html':
            data = re.sub(rb'<script type="module" src="/hub/play-signal.mjs"[^>]*></script>', b'', data)
        if name.endswith(('.html', '.mjs')):
            for dep in re.findall(rb'["\']\./([\w.-]+\.(?:mjs|css))["\']', data):
                if dep.decode() not in files:
                    raise ValueError(f'{name} requires {dep.decode()}')
        info = ZipInfo(name, (2020, 1, 1, 0, 0, 0))
        info.external_attr = 0o100644 << 16
        archive.writestr(info, data, compress_type=ZIP_DEFLATED, compresslevel=9)
