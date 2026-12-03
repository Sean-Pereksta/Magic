"""Species-specific equipment mounts on the new 112 px turnarounds.

Each pose lists torso, near shoulder and cuff, then any visible far pieces.
Positive angles tilt the piece counterclockwise. South and north reflect
the opposite arm. The capuchin's raised tail passes in front of the back.
"""
from PIL import Image,ImageOps,ImageEnhance,ImageFilter,ImageDraw

mounts={
'gorilla':[
 ((59,55,23,16,0),(39,43,23,20,-17),(40,80,18,14,8)),
 ((48,37,24,18,26),(53,44,25,22,-6),(58,81,19,14,17),(84,44,13,15,18),(82,74,15,11,5)),
 ((48,45,34,23,15),(65,45,25,22,0),(80,82,18,14,23)),
 ((56,43,33,24,31),(69,37,22,20,19),(87,78,16,12,25)),
 ((58,41,40,28,0),(37,42,17,17,-27),(29,73,12,10,-8))],
'chimpanzee':[
 ((61,49,21,13,0),(43,38,18,16,-21),(43,82,15,12,3)),
 ((49,32,23,16,28),(51,40,20,17,-10),(64,81,14,12,27),(78,39,10,12,12),(85,76,12,10,9)),
 ((49,43,34,21,16),(65,43,19,18,0),(80,79,13,12,25)),
 ((57,39,29,22,33),(70,34,18,17,13),(87,76,13,11,28)),
 ((58,35,34,26,0),(42,37,15,15,-26),(29,72,11,9,-12))],
'orangutan':[
 ((59,60,21,13,0),(35,43,23,22,-19),(37,80,19,14,-5)),
 ((47,39,23,20,29),(51,43,23,22,-7),(58,80,20,14,23),(83,47,10,14,16),(85,75,18,13,6)),
 ((49,44,31,25,23),(65,43,21,23,3),(79,81,20,14,22)),
 ((55,42,33,25,38),(70,38,24,23,14),(87,74,19,13,29)),
 ((58,41,39,29,0),(37,42,18,19,-24),(30,73,13,10,-12))],
'gibbon':[
 ((57,46,21,16,0),(42,35,17,16,-20),(36,80,13,11,12)),
 ((48,32,20,16,27),(51,38,18,17,-15),(54,80,13,11,24),(75,40,9,11,9),(81,72,11,10,17)),
 ((49,42,29,22,19),(65,40,18,17,-9),(68,80,13,11,24),None,(78,71,10,8,27)),
 ((59,42,30,21,32),(73,39,17,16,10),(83,81,11,10,21)),
 ((58,37,32,25,0),(42,39,14,15,-20),(31,71,11,9,-10))],
'mandrill':[
 ((58,60,17,11,0),(40,43,17,18,-18),(37,80,14,12,10)),
 ((50,38,23,19,28),(53,44,21,20,-6),(56,81,14,12,24),None,(80,74,12,10,23)),
 ((51,44,32,24,14),(65,46,20,20,-6),(73,80,14,12,25),None,(81,75,10,9,23)),
 ((57,43,31,24,34),(72,41,20,19,12),(80,80,13,11,20)),
 ((58,38,33,25,0),(41,42,15,16,-22),(31,72,11,10,-6))],
'capuchin':[
 ((56,64,15,11,0),(43,56,14,14,-19),(40,82,11,9,2)),
 ((51,49,21,15,11),(56,56,16,15,-12),(52,82,11,10,19),None,(74,79,10,8,9)),
 ((52,51,25,18,3),(68,54,16,15,-8),(69,82,11,9,21),None,(78,76,9,8,20)),
 ((60,49,24,19,23),(76,51,14,14,11),(80,81,10,9,20)),
 ((56,50,29,20,0),(42,52,12,13,-24),(37,77,9,8,-7))],
'king':[
 ((57,58,27,20,0),(35,42,25,23,-14),(34,80,20,15,10)),
 ((46,39,25,21,22),(48,44,26,24,-10),(53,81,21,15,20),(85,44,12,14,18),(87,79,16,13,0)),
 ((52,43,32,24,19),(65,43,27,24,2),(82,81,20,15,23)),
 ((60,40,35,26,30),(72,42,25,23,10),(87,78,18,14,23)),
 ((58,39,38,26,0),(38,42,21,21,-20),(29,78,14,11,-8))]
}


def equip(tile, name, direction, style, gear):
    """Attach armor before posing so worn pieces share the body motion."""
    d = direction
    fit = mounts.get(name, mounts['king'])[d]
    scale = (.85, 1, 1.12, .92, 1, 1.04, 1.11, .96)[style]
    result = tile.copy()

    def stamp(part, at, mirror=False, shade=1):
        if not at:
            return
        x,y,w,h,angle = at
        factor = scale if part < 2 else min(1,scale)
        rect = (128*part,128*style,128*(part+1),128*(style+1))
        piece = gear.crop(rect)
        piece = piece.crop(piece.getbbox())
        if mirror:
            piece = ImageOps.mirror(piece)
        piece = ImageEnhance.Brightness(piece).enhance(shade)
        piece = piece.resize((round(w*factor),round(h*factor)),Image.Resampling.LANCZOS)
        piece = piece.rotate(angle,resample=Image.Resampling.BICUBIC,expand=True)
        origin = (x-piece.width//2,y-piece.height//2)
        shadow = Image.new('RGBA',piece.size,'black')
        shadow.putalpha(piece.getchannel('A').filter(ImageFilter.GaussianBlur(.65)).point(lambda a:a*.6))
        result.alpha_composite(shadow,(origin[0],origin[1]+1))
        result.alpha_composite(piece,origin)

    if d in (0,4):
        for part,at in enumerate(fit[1:]):
            x,y,w,h,angle = at
            stamp(part,(2*fit[0][0]-x,y,w,h,-angle),True,.82)
    else:
        for part,at in enumerate(fit[3:]):
            if d==1 and part==0:
                # The muzzle hides the far shoulder in this view.
                continue
            stamp(part,at,True,.68)
    stamp(3 if d==0 else 2,fit[0])
    stamp(0,fit[1],d==3)
    stamp(1,fit[2])
    if d==0:
        # Keep projecting muzzles in front of the chest medallion.
        muzzle={'gorilla':(50,31,68,51),'chimpanzee':(53,28,69,47),
                'orangutan':(46,28,70,55),'gibbon':(49,25,64,42),
                'mandrill':(49,31,66,52),'capuchin':(47,44,64,62)}
        mask=Image.new('L',tile.size)
        ImageDraw.Draw(mask).ellipse(muzzle.get(name,(47,28,66,49)),fill=255)
        result.paste(tile,mask=mask.filter(ImageFilter.GaussianBlur(.5)))
    if name=='capuchin' and d==4:
        # The raised tail lies over the center of the back plate.
        result.paste(tile.crop((51,31,61,63)),(51,31))
    return result
