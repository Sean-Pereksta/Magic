/* Preserve the underlying road, water and collision map. Habitat boundaries
   follow the seeded districts, with local lowlands and exposed ridges. */
(()=>{
 const colors={Rainforest:'12,101,69','Bamboo groves':'108,145,50','Flooded marsh':'35,116,127','Snow country':'201,223,235','Mountain valley':'92,114,144','Lost city':'137,103,90','Orchard meadows':'172,149,55'};
 function label(w,x,y,t=w.terrain(x,y)){
   const role=w.districtAt(x,y).role;
   if(t.biome==='wetland'||t.water)return 'Flooded marsh';
   if(t.biome==='ruins')return 'Lost city';
   if(role==='highlands')return t.biome==='rocky'||Math.sin(x/490)+Math.cos(y/470)>.45?'Snow country':'Mountain valley';
   if(role==='research'||role==='military')return 'Lost city';
   if(role==='farmland')return 'Orchard meadows';
   if(role==='watershed'||Math.sin(x/610)+Math.cos(y/530)<-.65)return 'Bamboo groves';
   return 'Rainforest';
 }
 function detail(c,h,x,y,n,art){
   if(h==='Snow country'){
     c.fillStyle='#d8f0ff66';c.beginPath();c.ellipse(x,y,12+n*21,5+n*8,0,0,7);c.fill();
     if(n>.73)art(c,'mossRock',33,29,x,y);
   }else if(h==='Bamboo groves'&&n>.56){
     for(let i=-2;i<=2;i++){
       const a=x+i*3,b=y-18-18*Math.sin(i+n)**2;
       c.fillStyle=i%2?'#819a45':'#456d39';c.fillRect(a,b,2,y-b);
       for(let j=0;j<3;j++){c.fillStyle=j%2?'#b6c75c':'#54894c';c.beginPath();c.ellipse(a+(j%2?4:-4),b+j*5,6,1.5,j%2?-.55:.55,0,7);c.fill()}
     }
   }else if(h==='Lost city'&&n>.58){
     c.save();c.translate(x,y);c.transform(.8,.42,-.8,.42,0,0);
     for(let i=0;i<3;i++){c.fillStyle=['#6b6b6288','#82857866','#55555799'][i];c.fillRect(i*13,0,12,17)}
     c.restore();art(c,'grass',28,18,x,y);
   }else if(h==='Mountain valley'&&n>.62)art(c,'mossRock',44,37,x,y);
   else if(n>.48){
     art(c,'grass',50,32,x,y);
     for(let i=0;i<6;i++){c.fillStyle=h==='Orchard meadows'?'#ffcf76':h==='Flooded marsh'?'#a79de4':'#ef8257';c.fillRect(x+Math.sin(i*8)*12,y-4-i*2,2,2)}
   }
 }
 function growth(site,time){return site.cleared||site.liberated?Math.min(1,Math.max(0,(time-(site.conquestReward?.claimedAt??site.rewildAt??time))/240)):0}
 window.ATSHabitats={label,colors,detail,growth};
 const P=ATSGame.prototype,old=P.tickColonies;
 P.tickColonies=function(...args){
   const result=old.apply(this,args);
   if(this.time<(this.nextGroveTick||0))return result;
   this.nextGroveTick=this.time+5;
   for(const s of this.world.sites.values()){
     if(!s.cleared&&!s.liberated)continue;
     s.rewildAt??=this.time;
     if(growth(s,this.time)<1||this.time<(s.nextHarvest||0))continue;
     if(Math.hypot(this.king.x-s.x,this.king.y-s.y)>(s.radius||180))continue;
     s.nextHarvest=this.time+90;this.food+=8;this.notify?.('Restored grove  +8 food');
   }
   return result;
 };
})();
