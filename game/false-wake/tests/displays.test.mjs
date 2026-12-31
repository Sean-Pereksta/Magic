import test from 'node:test';
import assert from 'node:assert/strict';
import { frameSize, paintSecond, localDisplays } from '../displays.mjs';

test('The browser keeps identical whole-pixel halves after resize and zoom', () => {
  assert.deepEqual(frameSize(1120,630,1,true),{width:2240,height:630});
  assert.deepEqual(frameSize(1120,630,1,false),{width:1120,height:630});
  assert.deepEqual(frameSize(1005,622,1.25,true),{width:2512,height:777});
  assert.deepEqual(frameSize(3840,2160,2,true),{width:3840,height:1080});
  assert.deepEqual(frameSize(0,0,1,true),{width:2,height:1});
});

test('Only Pilot 2 pixels are submitted, including after a resize', () => {
  const requests=[], canvas={};
  const target={canvas,drawImage:(...args)=>requests.push(args.slice(1))};
  for(const [width,height] of [[2280,690],[1501,600],[2048,640]]) paintSecond({width,height},target);
  assert.deepEqual(requests,[[1140,0,1140,690,0,0,1140,690],[1024,0,1024,640,0,0,1024,640]]);
  assert.deepEqual(canvas,{width:1024,height:640});
});

function fixture() {
  const host = new EventTarget(), screen = { style:{} };
  const frames = [], guests = [];
  const element = tag=>({textContent:'',hidden:false,tag,children:[],setAttribute(){},
    append(item){this.children.push(item);},getContext(){ return {canvas:this,drawImage(...args){frames.push(args.slice(1));}}; }});
  Object.assign(host,{innerWidth:1120,innerHeight:630,devicePixelRatio:1,document:{title:'Menu'},
    open(){
      const page={title:'',head:element('head'),body:element('body'),createElement:element};
      const guest={document:page,closed:false,close(){this.closed=true;}};
      guests.push(guest);return guest;
    }});
  const link=localDisplays(screen,host);
  return {host,screen,frames,guests,link};
}

test('Launch waits for a second window, pause covers it and returning restores the original canvas', () => {
  const {host,screen,frames,guests,link}=fixture();
  assert.equal(link.ready(),false);
  link.open('HUNTER'); link.open('HUNTER');
  assert.equal(guests.length,1);
  assert.equal(link.ready(),true);
  const [image,cover]=guests[0].document.body.children;
  assert.equal(image.hidden,true);
  link.begin();
  link.present();
  assert.equal(screen.width,2240);
  assert.equal(screen.style.clipPath,'inset(0 50% 0 0)');
  assert.equal(frames.length,0);
  link.fly();link.present();
  assert.equal(frames.length,1);
  assert.equal(cover.hidden,true);
  link.cover('Paused');link.present();
  assert.equal(image.hidden,true);
  assert.equal(cover.hidden,false);
  assert.equal(frames.length,1);
  guests[0].close();
  assert.equal(link.ready(),false);
  link.open('HUNTER');link.present();
  assert.equal(frames.length,1);
  link.fly();link.present();
  assert.equal(frames.length,2);
  host.innerWidth=913;host.dispatchEvent(new Event('resize'));
  assert.equal(screen.width,1826);
  host.dispatchEvent(new Event('pagehide'));
  assert.equal(guests[1].closed,true);
  assert.equal(screen.width,913);
  assert.equal(screen.style.clipPath,'');
  assert.equal(host.document.title,'Menu');
  assert.equal(link.ready(),false);
});

test('A blocked popup or a navigated window receives no frames', () => {
  const {host,screen,link,guests,frames}=fixture();
  const allow=host.open;
  host.open=()=>null;
  link.open('DESTROYER');
  assert.equal(link.ready(),false);
  assert.equal(screen.width,1120);
  host.open=allow;
  link.open('DESTROYER');link.begin();link.fly();
  Object.defineProperty(guests[0],'document',{get(){throw Error('different origin');}});
  link.present();
  assert.equal(link.ready(),false);
  assert.equal(frames.length,0);
  link.finish();
  assert.equal(guests[0].closed,false);
});
