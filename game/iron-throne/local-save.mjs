// Autosaves must finish before a turn is committed, including during pagehide.
// Keep small saves as JSON. A large world can outgrow the origin's localStorage
// allowance on its own, or share the space with the independent East Bridge slot.
// The local representation is a bounded LZ77 stream of UTF-8 bytes. Downloads
// and the multiplayer protocol keep their existing formats.
const HEADER='IT-LZ1:';
const WINDOW=32767, MAX_MATCH=32767, PACK_AT=3_000_000;
export const SAVE_LIMIT=12_000_000;

export function packSave(json) {
  if(json.length>SAVE_LIMIT)throw new Error('Campaign exceeds the save size limit.');
  const input=new TextEncoder().encode(json);
  const last=new Uint32Array(1<<17);
  const pieces=[HEADER,String(input.length),':'];
  const block=new Uint16Array(8192);
  let used=0;
  function emit(code){
    block[used++]=code;
    if(used===block.length){pieces.push(String.fromCharCode(...block));used=0;}
  }
  for(let i=0;i<input.length;){
    if(i+4<=input.length){
      const word=input[i]<<24|input[i+1]<<16|input[i+2]<<8|input[i+3];
      const bucket=Math.imul(word,0x9e3779b1)>>>15;
      const start=last[bucket]-1;
      last[bucket]=i+1;
      if(start>=0&&i-start<=WINDOW){
        const limit=Math.min(input.length-i,MAX_MATCH);
        let length=0;
        while(length<limit&&input[start+length]===input[i+length])length++;
        // One UTF-16 unit per literal byte, two for a length / distance pair.
        // These codes stay below the surrogate range even at the maximum.
        if(length>=4){emit(256+length);emit(i-start);i+=length;continue;}
      }
    }
    emit(input[i++]);
  }
  if(used)pieces.push(String.fromCharCode(...block.subarray(0,used)));
  return pieces.join('');
}

export function unpackSave(value) {
  if(!value.startsWith(HEADER))return value;
  const corrupt=()=>{throw new Error('Damaged local campaign.');};
  const split=value.indexOf(':',HEADER.length);
  if(split<0||split>HEADER.length+8)corrupt();
  const length=Number(value.slice(HEADER.length,split));
  if(!Number.isSafeInteger(length)||length<1||length>3*SAVE_LIMIT)corrupt();
  const out=new Uint8Array(length);
  let used=0;
  for(let i=split+1;i<value.length;i++){
    const token=value.charCodeAt(i);
    if(used>=length)corrupt();
    if(token<256){out[used++]=token;continue;}
    const count=token-256,back=value.charCodeAt(++i);
    if(count<4||count>MAX_MATCH||used+count>length||!back||back>WINDOW||back>used)corrupt();
    // Matches may overlap, as when expanding a run of the same character.
    for(let n=0;n<count;n++){out[used]=out[used-back];used++;}
  }
  if(used!==length)corrupt();
  const text=new TextDecoder('utf-8',{fatal:true}).decode(out);
  if(text.length>SAVE_LIMIT)corrupt();
  return text;
}

export function writeLocalSave(storage,key,json) {
  if(json.length<PACK_AT){
    try{storage.setItem(key,json);return json;}
    catch(error){if(error?.name!=='QuotaExceededError')throw error;}
  }
  // Never remove the old snapshot to free space. Each successful setItem
  // replaces one slot atomically. Return the exact value for stale-tab checks.
  const packed=packSave(json);
  storage.setItem(key,packed);
  return packed;
}
