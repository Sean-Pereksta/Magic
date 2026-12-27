// Atlas coordinates are explicit so adding or reordering troops can't shift existing portraits.
export const PORTRAITS = Object.freeze([
  'rifleman','vrocket','vguard','miner', 'medic','suppressor','shieldcap','marksman',
  'emp','railbreaker','signalhawk','phaser', 'blade','storm','guardian','wardmaker',
  'architect','golem','runebinder','chronoweaver', 'miragewarden','hellspawn','roach','defiler',
  'blood','spitter','matron','viper', 'carrion','burrower','siphonleech','hiveherald'
]);
export const NEW_PORTRAITS=Object.freeze([
  'flakgunner','breachram','bunkertrooper','eclipseweaver','soulshepherd','gravitytitan',
  'huskeater','scentstalker','luremaw'
]);
export function painting(key) {
  const j=NEW_PORTRAITS.indexOf(key);
  if(j>=0){
    const atlas=new URL('./portraits-3.webp',import.meta.url).href;
    return `<span class="ff-painting" aria-hidden="true"><i style="background-image:url('${atlas}');background-size:300% 300%;background-position:${(j%3)*50}% ${Math.floor(j/3)*50}%"></i></span>`;
  }
  const i = PORTRAITS.indexOf(key);
  if (i < 0) return '';
  const src = new URL(i < 16 ? './portraits-1.webp' : './portraits-2.webp',import.meta.url).href;
  return `<span class="ff-painting" aria-hidden="true"><i style="background-image:url('${src}');background-position:${(i%4)*100/3}% ${(Math.floor(i/4)%4)*100/3}%"></i></span>`;
}

