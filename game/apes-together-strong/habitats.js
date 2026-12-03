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
 function detail(c,h,x,y,n){
   const tiles={'Bamboo groves':[60,60],'Flooded marsh':[61,68],'Snow country':[62,67],'Lost city':[63,69],Rainforest:[64,64],'Orchard meadows':[65,65],'Mountain valley':[66,66]};
   if(n<.58||!tiles[h])return;
   const size=(h==='Bamboo groves'||h==='Lost city'?60:39)*(.65+n*.5);
   window.ATSPainted?.draw(c,tiles[h][n>.86?1:0],x,y+6,size,size);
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
