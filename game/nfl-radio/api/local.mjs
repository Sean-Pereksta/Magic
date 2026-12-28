// Optional, read-only JSON endpoints for local clients that don't use ES modules.
import {createServer} from 'node:http';
import {pathToFileURL} from 'node:url';
import {createRadio} from '../radio-api.mjs';

export function localApi({fetcher}={}){
  return createServer(async (req,res)=>{
    const reply=(status,data)=>{
      if(res.destroyed)return;
      res.writeHead(status,{'Content-Type':'application/json; charset=utf-8','Cache-Control':'no-store'});
      res.end(JSON.stringify(data));
    };
    if(req.method!=='GET')return reply(405,{error:'Use GET'});
    const match=/^\/v1\/(nfl|college)\/(games|summary|roster)(?:\/(\d{1,16}))?$/.exec(req.url);
    if(!match||(match[2]==='games'?match[3]:!match[3]))return reply(404,{error:'Unknown route'});
    const [,league,method,id]=match;
    const radio=createRadio({league,fetcher});
    const controller=new AbortController();
    res.on('close',()=>controller.abort());
    try{
      const data=method==='games'?await radio.games(controller.signal):await radio[method](id,controller.signal);
      reply(200,data);
    }catch(error){
      reply(error.name==='TimeoutError'?504:502,{error:'Game data unavailable'});
    }
  });
}

if(process.argv[1]&&import.meta.url===pathToFileURL(process.argv[1]).href){
  const server=localApi();
  server.listen(8787,'127.0.0.1',()=>console.log('NFL Radio API listening at http://127.0.0.1:8787/v1/nfl/games'));
}
