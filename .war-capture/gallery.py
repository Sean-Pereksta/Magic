import json
from pathlib import Path
from PIL import Image, ImageDraw, ImageFont, ImageOps

staging = Path('.war-capture')
art = Path('game/history-rush/art')
sheet = Image.new('RGB',(2140,940),'#152a24')
draw = ImageDraw.Draw(sheet)
def font(face,size):
    return ImageFont.truetype('/usr/share/fonts/truetype/dejavu/DejaVu'+face+'.ttf',size)
draw.rectangle((0,0,2140,9), fill='#d6ae63')
draw.text((55,32),'History Rush',fill='#f1e5c5',font=font('Serif-Bold',70))
draw.text((2085,62),'War campaigns',anchor='ra',fill='#dfc58c',font=font('Sans',35))
draw.line((55,133,2085,133),fill='#677869',width=2)
for index,board in enumerate(json.loads((staging/'info.json').read_text())):
    ident = board['id']
    thumb = Image.open(staging/(ident+'-clean.png')).convert('RGB')
    thumb.thumbnail((1000,650),Image.Resampling.LANCZOS)
    thumb.save(art/('board-'+ident+'.jpg'),quality=87,optimize=True)
    shot = Image.open(staging/(ident+'.png')).convert('RGB')
    x = 55+index*1028
    preview = ImageOps.contain(shot,(1002,652),Image.Resampling.LANCZOS)
    sheet.paste(preview,(x,150))
    draw.text((x,817), board['name'], fill='#f2e6c9',font=font('Serif-Bold',39))
    war = 'American Revolution' if ident == 'american-revolution' else 'Greco-Persian Wars'
    caption = war+'  /  '+board['chapter']
    draw.text((x,878),caption,fill='#d2c8b3',font=font('Sans',23))
out=Path('docs/history-rush')
out.mkdir(parents=True,exist_ok=True)
sheet.save(out/'History-Rush-War-Campaigns.jpg',quality=91,optimize=True)
