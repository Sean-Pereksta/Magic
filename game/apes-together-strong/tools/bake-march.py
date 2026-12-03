"""Bake fixed-origin motion sheets. Run with Python, Pillow and NumPy."""
from pathlib import Path
import json, math, hashlib
import numpy as np
from PIL import Image

root = Path(__file__).resolve().parents[1] / 'assets'
out = root / 'visual/march'
out.mkdir(exist_ok=True)
manifest = dict(version=1, atlases=[])
N = 12
Y,X = np.indices((112,112),dtype=float)
species = 'gorilla chimpanzee orangutan gibbon mandrill capuchin'.split()
kings = 'ironback shadowhand emberwood'.split()
gloves = [(42,65,70,65),(51,67,76,62),(67,66,73,58),(74,65,76,63),(42,65,70,65)]
knuckles = [(36,94,76,94),(57,94,86,87),(77,94,88,83),(79,85,91,82),(32,85,80,85)]

def stride(tile,d,k,human):
    # Each limb pivots below the shoulder or hip. Composite independently
    # so passing feet can overlap without stretching the space between them.
    src=np.asarray(tile)
    t=2*math.pi*(k-1)/N
    side=math.sin(d*math.pi/4)
    depth=math.cos(d*math.pi/4)
    pivot=69 if human else 51
    split=[56,55,56,54,56][d]
    hands=list((gloves if human else knuckles)[d])
    if not k:return tile,hands
    sway=1.15*math.sin(t)
    dip=1.6*math.sin(t)**2
    weight=np.clip((Y-pivot)/(96-pivot),0,1)
    result=Image.new('RGBA',tile.size)
    # In profile the far arm and leg pass behind the near pair.
    for far,sign in ([(True,-1),(True,1)] if d==2 and not human else [])+[(False,-1),(False,1)]:
        phase=sign*(-1 if far else 1)
        swing=phase*math.cos(t)
        lift=max(0,phase*math.sin(t))
        dx=side*swing*(9 if human else 7)
        dy=depth*swing*3.5-5.5*lift-(6 if far else 0)
        # Knee bends forward during recovery. The head and chest stay rigid.
        bend=side*lift*3*np.sin(weight*math.pi)
        u=np.rint(X-sway*(1-weight)-dx*weight-bend).astype(int)
        v=np.rint(Y-dip*(1-weight)-dy*weight).astype(int)
        pixels=src[v.clip(0,111),u.clip(0,111)].copy()
        overlap=1+np.maximum(0,pivot+17-Y)*.55
        pixels[((u-split)*sign < -overlap)&(Y>pivot) | ((Y<=pivot)&(sign==1))]=0
        if far:
            pixels[Y<pivot+8]=0
            pixels[:,:,:3]=(pixels[:,:,:3]*.61).astype('uint8')
        result.alpha_composite(Image.fromarray(pixels))
        if far:continue
        for n in (0,2):
            if (hands[n]>=split)!=(sign==1):continue
            w=np.clip((hands[n+1]-pivot)/(96-pivot),0,1)
            hands[n]=round(hands[n]+sway*(1-w)+dx*w)
            hands[n+1]=round(hands[n+1]+dip*(1-w)+dy*w)
    return result,hands

def bake(name,tiles,human=False,upgrade=False):
    size=68 if upgrade else 112
    sheet=Image.new('RGBA',((N+1)*size,5*size))
    anchors=[]
    for d,tile in enumerate(tiles):
        for k in range(N+1):
            frame,hands=stride(tile,d,k,human)
            box=frame.getbbox()
            assert box and min(box[0],box[1],112-box[2],112-box[3])>=1,(name,d,k,box)
            if size!=112:frame=frame.resize((size,size),Image.Resampling.LANCZOS)
            sheet.alpha_composite(frame,(k*size,d*size))
            anchors.append([round(x*size/112,2) for x in hands])
    # A short alpha ramp keeps pixel edges legible and suppresses the tiny
    # resampling halos that otherwise consume space in the offline bundle.
    sheet.putalpha(sheet.getchannel('A').point(lambda a:round(a/51)*51))
    target=out/(name+'.webp')
    sheet.save(target,quality=58 if upgrade else 79,method=5)
    manifest['atlases'].append(dict(id='characters-march-'+name,file='march/'+target.name,
        width=sheet.width,height=sheet.height,columns=N+1,rows=5,frameCount=5*(N+1),
        sha256=hashlib.sha256(target.read_bytes()).hexdigest(),hands=anchors,upgrade=upgrade))

for file,names in [('apes',species),('kings',kings),('soldiers',['human'+str(n) for n in range(4)])]:
    src=Image.open(root/'march'/(file+'.webp')).convert('RGBA')
    for i,name in enumerate(names):
        bake(name,[src.crop((112*d,112*i,112*d+112,112*i+112)) for d in range(5)],file=='soldiers')

# Retain each unlocked suit's painted silhouette. Normalize its five resting
# views once, so the stride never inherits different crop origins per foot.
armor=root/'visual/armor-sprites/manifest.json'
if armor.exists():
    data=json.loads(armor.read_text())
    for atlas in data['atlases']:
        name=atlas['id'].removeprefix('characters-')
        if name.endswith('-base'):continue
        src=Image.open(root/'visual'/atlas['file']).convert('RGBA')
        tiles=[]
        spec=data['sheets'][name]
        for d,row in enumerate(spec['motionRows']):
            row,col=spec.get('overrides',{}).get('m%d:0'%d,[row,0])
            f=data['characterFrames'][name]['%d:%d'%(row,col)]
            x,y=f['x'],f['y']
            crop=src.crop((x,y,x+f['w'],y+f['h']))
            crop=crop.crop(crop.getbbox())
            scale=min(86/crop.height,88/crop.width)
            crop=crop.resize((round(crop.width*scale),round(crop.height*scale)),Image.Resampling.LANCZOS)
            tile=Image.new('RGBA',(112,112))
            tile.alpha_composite(crop,(56-crop.width//2,100-crop.height))
            tiles.append(tile)
        bake(name,tiles,upgrade=True)
(out/'manifest.json').write_text(json.dumps(manifest,separators=(',',':'))+'\n',encoding='utf8')
print(len(manifest['atlases']),'sheets',sum(p.stat().st_size for p in out.glob('*.webp')),'bytes')

