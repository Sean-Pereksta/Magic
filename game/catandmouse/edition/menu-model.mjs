import * as T from './three.module.js';
import { ModelBatch } from './models.mjs';

// One renderer per book view, shared by every selection in the catalog.
export function exhibit(canvas,settings) {
  const renderer=new T.WebGLRenderer({canvas,alpha:true,antialias:true});
  renderer.setPixelRatio(Math.min(2,devicePixelRatio||1));
  const scene=new T.Scene(), camera=new T.OrthographicCamera(-1,1,1,-1,.01,40);
  const models=new ModelBatch(scene);
  const key=new T.DirectionalLight(0xffdaa1,2.1), rim=new T.DirectionalLight(0x82deed,1.65);
  key.position.set(3,5,1); rim.position.set(-2,2,-4);
  scene.add(key,rim,new T.HemisphereLight(0xfff6dd,0xb19498,1.75));
  let last=-Infinity, frame, kind, id, a=.84;
  function draw(t) {
    if(!settings.reduced) frame=requestAnimationFrame(draw);
    if(document.hidden||t-last<33||!id)return;
    last=t;
    const w=canvas.clientWidth,h=canvas.clientHeight;
    if(!w||!h)return;
    const span=id==='cat'?1.97:kind==='building'?1.2:1.04;
    camera.left=-(camera.right=span*Math.max(1,w/h));
    camera.bottom=-(camera.top=span*Math.max(1,h/w));
    camera.updateProjectionMatrix();
    renderer.setSize(w,h,false);
    const focus = id==='cat'? .82 : kind==='building'?.66:.42;
    camera.position.set(4*Math.cos(a),2.25+focus,4*Math.sin(a));
    camera.lookAt(0,focus,0);
    a+=.008;
    models.begin(t, settings.reduced,false);
    models.draw({id,type:id,hp:10,maxHp:10},kind);
    models.end();
    renderer.render(scene,camera);
  }
  function refresh() { cancelAnimationFrame(frame);last=-Infinity;draw(performance.now()); }
  const observer=new ResizeObserver(refresh);
  observer.observe(canvas);
  return { select(category,type){ kind=category;id=type;a=.84;refresh(); },
    dispose(){ cancelAnimationFrame(frame);observer.disconnect();models.dispose();renderer.dispose();renderer.forceContextLoss(); } };
}
