// Layered skyline in the hero hall, assembled once on first entry. The two
// citadels flank the river so the silhouette of the selected hero stays clear.
export function dusk(host){
  const repeat=(n,fn)=>Array.from({length:n},(_,i)=>fn(i)).join('');
  const random=i=>Math.abs(Math.sin(i*7.43+1.729)*9277)%1;
  const ridge=(j,y,h,color)=>{
    let last=0,points='M-80 900';
    for(let i=0;i<38;i++){
      const x=i*48-64,dy=y-random(369*j+i)*h;
      points+='L'+(x-17)+' '+((dy+last)*.5+14)+' '+x+' '+dy;
      last=dy;
    }
    return '<path fill="'+color+'" d="'+points+'V900Z"/>';
  };
  const castle=(x,y,mirror)=>{
    const standard=mirror?'#ed4764':'#27c6de';
    const tower=(dx,dy,k)=>`
      <g transform="translate(${dx} ${dy}) scale(${k})">
        <path d="M-25 55V-74H25V55Z" fill="url(#hall-stone)"/>
        <path d="M15-74V56H25V-74Z" fill="#f3c0b9" opacity=".6"/>
        <path d="M-29-50H30M-29-72H30M-27 9H28" stroke="#cd9984" stroke-width="6"/>
        <path d="M-36-73Q-6-110 0-155Q5-110 36-73Z" fill="#1a2750"/>
        <path d="M0-155Q7-108 36-73H15Z" fill="${standard}"/>
        <path d="M-34-73H36M0-146V-194" stroke="#ffe69d" stroke-width="3"/>
        <path class="hall-banner" d="M-1-188Q-20-198-40-188T-73-187L-61-177L-72-164Q-55-160-37-167T-1-166Z" fill="${standard}"/>
        <path d="M-5-24V-35L0-41L5-35V-24ZM-5-2V-13L0-19L5-13V-2Z" fill="#ffe5b0"/>
      </g>`;
    return `
      <g transform="translate(${x} ${y}) scale(${mirror?-1:1} 1)">
        ${tower(-60,-68,.86)}${tower(-15,-95,1.18)}${tower(38,-48,.8)}${tower(84,-6,.65)}
        <path d="M-138 0H-98V-18H-76V-8H-60V-18H-40V-8H-20V-18H0V-8H20V-18H40V-8H60V-18H85V0H100V62H-138Z" fill="url(#hall-stone)"/>
        <path d="M-127 1H94V6H-127Z" fill="#f7c389"/>
        ${tower(-80,27,1.2)}${tower(52,26,.9)}
        <path d="M-29 50V30Q-19 7-6 30V50Z" fill="#ffd28e"/>
        <path d="M-202 20L-115 42L-36 29L-6 47L83 35L132 70L103 121L87 143L65 237L33 217L-69 340H-193Z" fill="url(#hall-crag)"/>
        <path d="M83 38L132 70L103 121L87 143L65 237L29 218L86 117L54 93Z" fill="#7483ae" opacity=".65"/>
        <path d="M-47 41L0 46L-18 305H-53Z" fill="url(#hall-falls)"/>
        <path class="hall-water" d="M-25 48L-36 230M-5 54L-14 219M-38 54L-43 225" fill="none" stroke="#ebfff8" opacity=".8" stroke-width="4" stroke-dasharray="29 45 11 18"/>
        ${repeat(20,i=>`<use href="#hall-pine" transform="translate(${i*18-208} ${65+random(i)*49}) scale(${.4+random(i+61)*.74})" fill="${i%2?'#213558':'#334c70'}"/>`)}
      </g>`;
  };
  host.innerHTML=`<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 1600 900" preserveAspectRatio="none">
    <defs>
      <linearGradient id="hall-sky" x2="0" y2="1"><stop stop-color="#07123a"/><stop offset=".29" stop-color="#405b9d"/><stop offset=".47" stop-color="#ee999a"/><stop offset=".62" stop-color="#ffcc83"/><stop offset="1" stop-color="#28476b"/></linearGradient>
      <radialGradient id="hall-sun"><stop stop-color="#ffffd6"/><stop offset=".26" stop-color="#ffe59a"/><stop offset="1" stop-color="#ffae78" stop-opacity="0"/></radialGradient>
      <linearGradient id="hall-stone"><stop stop-color="#101d43"/><stop offset=".48" stop-color="#434577"/><stop offset="1" stop-color="#967a92"/></linearGradient>
      <linearGradient id="hall-falls" x2="0" y2="1"><stop stop-color="#f7faf1"/><stop offset=".28" stop-color="#79e8ff"/><stop offset="1" stop-color="#489bca" stop-opacity="0"/></linearGradient>
      <linearGradient id="hall-crag"><stop stop-color="#071937"/><stop offset="1" stop-color="#415981"/></linearGradient>
      <linearGradient id="hall-lake" x2="0" y2="1"><stop stop-color="#f4bcb0"/><stop offset=".3" stop-color="#7f9fd1"/><stop offset="1" stop-color="#174269"/></linearGradient>
      <path id="hall-pine" d="M-24 0L-8-22L-18-20L-4-41L-13-39L0-70L14-39L7-41L19-16L11-21L27 0Z"/>
    </defs>
    <path fill="url(#hall-sky)" d="M0 0H1600V900H0Z"/>
    <ellipse cx="818" cy="447" rx="405" ry="360" fill="url(#hall-sun)"/>
    <circle cx="822" cy="442" r="92" fill="#fff4b8"/>
    ${repeat(95,i=>`<circle cx="${1600*random(i)}" cy="${340*random(i+67)}" r="${random(i+264)*2.1+.45}" fill="#fff1dd" opacity="${.35+.58*random(i+2)}"/>`)}
    <g class="hall-clouds" opacity=".22" fill="#ffe2cf">
      ${repeat(23,i=>`<path transform="translate(${1450*random(i+420)} ${184+random(i+33)*210}) scale(${random(i+199)*.9+.42})" d="M-50 4Q6-18 47-9Q80-52 123-28Q179-28 195-9L335 6Z"/>`)}
    </g>
    ${ridge(5,530,185,'#a77693')}${ridge(2,560,150,'#6c6494')}${ridge(4,587,125,'#4b558b')}
    <path fill="url(#hall-lake)" d="M0 532H1600V900H0Z"/>
    ${repeat(50,i=>`<ellipse cx="${500+600*random(i+72)}" cy="${535+random(i+306)*188}" rx="${10+68*random(i)}" ry="1.4" fill="#ffeee9" opacity=".42"/>`)}
    ${castle(475,412,false)}${castle(1125,421,true)}
    <g fill="#30305a" class="hall-birds">${repeat(7,i=>`<path transform="translate(${590+random(i)*360} ${260+random(i+125)*160}) scale(${random(i+7)+.45})" d="M-14-7Q-5-5 0 0Q6-7 16-7Q7-4 0 5Q-4-2-14-7"/>`)}</g>
    ${ridge(6,775,137,'#23416c')}
    ${repeat(116,i=>`<use href="#hall-pine" transform="translate(${i*14} ${770+random(i)*70}) scale(${1.3+random(i+3)*2+Math.abs(i-57)/18})" fill="${i%3?'#142f52':'#254468'}"/>`)}
    ${ridge(7,820,140,'#0d213f')}${ridge(8,860,102,'#081629')}
  </svg>`;
}
