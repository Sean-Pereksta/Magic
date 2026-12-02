from PIL import Image
from pathlib import Path

art = Path('game/history-rush/art')
source = Image.open('.war-capture/art.png').convert('RGB')
w, h = source.size
for key, bounds in [('american-revolution',(0,0,w,h//2)),('greco-persian-wars',(0,h//2+1,w,h))]:
    painting = source.crop(bounds)
    painting.save(art/(key+'-painted.jpg'),quality=85,optimize=True)
    # The setup page needs an image before its battlefield can be rendered.
    if not (art/('board-'+key+'.jpg')).is_file():
        painting.save(art/('board-'+key+'.jpg'),quality=83)
