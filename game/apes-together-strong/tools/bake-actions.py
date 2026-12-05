"""Append articulated action poses to fresh bake-march output, keeping grip anchors."""
import sys, math, hashlib, json
from pathlib import Path
from PIL import Image, ImageDraw
import numpy as np

root=Path(__file__).resolve().parents[1]/'assets/visual/march'
source=Path(sys.argv[1]) if len(sys.argv)>1 else root
data=json.loads((source/'manifest.json').read_text())
# Shoulder pivot and knuckle for each visible arm, in turnaround coordinates.
apes=[
 [(33,49,36,94),(78,49,76,94)],
 [(48,49,57,94),(79,51,87,86)],
 [(66,51,76,94),(77,52,88,82)],
 [(69,51,85,84),(78,52,90,82)],
 [(29,52,27,83),(83,52,85,83)]]
people=[
 [(41,45,42,64),(71,45,70,64)],
 [(43,45,51,65),(69,45,76,62)],
 [(51,45,67,64),(61,46,73,57)],
 [(62,46,75,63),(68,46,76,62)],
 [(40,45,40,64),(72,45,72,64)]]
def rot(x,y,r):
    t=math.radians(r)
    return x*math.cos(t)+y*math.sin(t),y*math.cos(t)-x*math.sin(t)

def pose(tile,d,human,col,rear=None):
    # Articulate the visible leading arm in profile. The opposite arm is
    # largely hidden by the torso. Keep the head, crown and hind legs intact.
    points=(people if human else apes)[d]
    src=Image.new('RGBA',(240,240));src.alpha_composite(tile,(64,64))
    body=src.copy();arms=[];hands=[];shifts=[]
    for i,(x,y,u,v) in enumerate(points):
        x+=64;y+=64;u+=64;v+=64
        lead=0 if d in (1,2,3) else 1
        angle=0
        if 13<=col<=16 and i==lead:angle=(col-12)*(.25)*(53 if human else 64)
        if 17<=col<=20:angle=(col-16)*.25*(80 if human else 116)
        if 21<=col<=23 and i!=lead:angle=(col-20)/3*90
        if 24<=col<=26 and human:angle=25+6*(col-24)
        if d in (2,3) and i==1:angle=0
        if d in (2,3) and 21<=col<=23 and i==0:angle=(col-20)*16
        if d in (0,4) and i==0:angle=-angle
        if d==1 and i==0 and 17<=col<=20:angle=-angle
        if d==3:angle*=.69
        if d==4:angle*=.7
        if human:
            # Keep sleeves joined to the jacket. Move each glove and blend
            # displacement through the elbow while holding the helmet and boots.
            lift=abs(angle)/80
            sx=lift*(6 if d in (1,2,3) or i else -6)
            sy=-lift*12
            shifts.append((u,v,sx,sy))
            hands.extend([u+sx,v+sy])
            continue
        dx,dy=rot(u-x,v-y,angle)
        hands.extend([x+dx,y+dy])
        if not angle:continue
        radius=10 if d==4 else 12
        mask=Image.new('L',src.size);pen=ImageDraw.Draw(mask)
        pen.line((x,y,u,v),fill=255,width=radius*2)
        for a,b in [(x,y),(u,v)]:pen.ellipse((a-radius,b-radius,a+radius,b+radius),fill=255)
        arm=Image.composite(src,Image.new('RGBA',src.size),mask)
        # Leave the shoulder seated and keep the far side of the body behind it.
        cut=mask.copy();pen=ImageDraw.Draw(cut)
        if d==0:
            pen.rectangle((120 if i else 64,y+10,176 if i else 120,174),fill=255)
        elif d==1:
            pen.rectangle((138 if i else 103,y+13,176 if i else 138,174),fill=255)
        elif d in (2,3):
            pen.rectangle((115 if d==2 else 135,y+12,176,174),fill=255)
        else:
            cut=Image.new('L',src.size);pen=ImageDraw.Draw(cut)
            pen.rectangle((142 if i else 64,y+9,176 if i else 98,174),fill=255)
        pen.rectangle((0,0,240,y+6),fill=0)
        body.paste((0,0,0,0),(0,0,240,240),cut)
        arms.append(arm.rotate(angle,Image.Resampling.BICUBIC,center=(x,y)))
    if arms:
        under=Image.new('RGBA',src.size)
        if d in (0,1):
            # The rear feet are normally occluded by the long knuckles.
            legs=(rear or tile).crop((30,48,82,101)).resize((39,48))
            rgb=np.array(legs);rgb[:,:,:3]=(rgb[:,:,:3]*.68).astype('uint8')
            under.alpha_composite(Image.fromarray(rgb),(101 if d==0 else 86,110))
        elif d==2:
            far=tile.crop((59 if d==2 else 71,52,106,101))
            rgb=np.array(far);rgb[:,:,:3]=(rgb[:,:,:3]*.64).astype('uint8')
            under.alpha_composite(Image.fromarray(rgb),(127 if d==2 else 132,111))
        under.alpha_composite(body);body=under
    for arm in arms:body.alpha_composite(arm)
    if human and col<27:
        yy,xx=np.indices((112,112),dtype=float)+64
        dx=dy=0
        total=0
        for u,v,sx,sy in shifts:
            weight=np.exp(-((xx-u-sx)**2+(yy-v-sy)**2)/290)
            dx=dx+weight*sx;dy=dy+weight*sy;total=total+weight
        den=np.maximum(1,total)
        warped=np.asarray(src)[np.rint(yy-dy/den).astype(int),np.rint(xx-dx/den).astype(int)]
        body.paste(Image.fromarray(warped),(64,64))
    if arms:
        # Remove disconnected edge fragments left by the moving limb masks.
        alpha=body.getchannel('A')
        solid=alpha.point(lambda v:255 if v>32 else 0)
        yy,xx=np.where(np.asarray(solid)>0)
        mid=np.argmin((xx-120)**2+(yy-115)**2)
        ImageDraw.floodfill(solid,(int(xx[mid]),int(yy[mid])),128)
        from PIL import ImageFilter
        keep=solid.point(lambda v:255 if v==128 else 0).filter(ImageFilter.MaxFilter(3))
        body.putalpha(Image.composite(alpha,Image.new('L',src.size),keep))
    anchor=[120,164]
    if col>=24:
        # Compress at impact, roll about the torso, then settle on the ground.
        fall=col>=27
        t=(col-26)/7 if fall else (col-23)/3
        angle=(-88*t if fall else 10*t)
        center=(120,124)
        body=body.rotate(angle,Image.Resampling.BICUBIC,center=center)
        sy=1-(.44*t if fall else .10*t)
        body=body.resize((240,round(240*sy)),Image.Resampling.LANCZOS)
        for j in (0,2):
            dx,dy=rot(hands[j]-120,hands[j+1]-124,angle)
            hands[j:j+2]=[120+dx,(124+dy)*sy]
        anchor[1]=body.getchannel('A').point(lambda v:255 if v>65 else 0).getbbox()[3]
    box=body.getbbox()
    # Store an explicit origin for every crop, including wide raised arms.
    # The draw scale compensates for packing so the torso never changes size.
    scale=min(1,106/max(box[2]-box[0],box[3]-box[1]))
    w,h=[round(z*scale) for z in (box[2]-box[0],box[3]-box[1])]
    ox,oy=(112-w)//2,(112-h)//2
    frame=Image.new('RGBA',(112,112))
    frame.alpha_composite(body.crop(box).resize((w,h),Image.Resampling.LANCZOS),(ox,oy))
    def convert(a):return [(v-box[j%2])*scale+(ox,oy)[j%2] for j,v in enumerate(a)]
    return frame,convert(hands),convert(anchor)+[scale]

def bake(s):
    name=Path(s['file']).name
    if s['columns']!=13:raise ValueError('Run bake-march.py first')
    old=Image.open(source/name).convert('RGBA');size=old.height//5
    new=Image.new('RGBA',(34*size,5*size));new.alpha_composite(old)
    hands=[];origins=[]
    for d in range(5):
        tile=old.crop((0,d*size,size,(d+1)*size)).resize((112,112),Image.Resampling.LANCZOS)
        hands.extend(s['hands'][d*13:d*13+13])
        for col in range(13,34):
            rear=old.crop((0,4*size,size,5*size)).resize((112,112),Image.Resampling.LANCZOS)
            frame,grips,origin=pose(tile,d,name.startswith('human'),col,rear)
            frame=frame.resize((size,size),Image.Resampling.LANCZOS)
            frame.putalpha(frame.getchannel('A').point(lambda v:round(v/51)*51))
            new.alpha_composite(frame,(col*size,d*size))
            hands.append([round(v*size/112,2) for v in grips])
            origins.append([round(v*size/112,2) for v in origin[:2]]+[round(origin[2],5)])
    target=root/name
    new.save(target,quality=81,method=4)
    s.update(width=new.width,columns=34,frameCount=170,hands=hands,origins=origins,
             sha256=hashlib.sha256(target.read_bytes()).hexdigest())
if __name__=='__main__':
    for sheet in data['atlases']:
        if not sheet['file'].startswith('march/armor-'):
            bake(sheet)
    (root/'manifest.json').write_text(json.dumps(data,separators=(',',':'))+'\n')

