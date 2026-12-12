// Canvas primitives shared by cached landscapes, terrain details and action art.
export const TAU = 2 * Math.PI;
export const wrap = (x, m) => x - m * Math.floor(x/m);
export function polygon(c, ink, ...points) {
  c.fillStyle = ink;
  c.beginPath();
  c.moveTo(points[0], points[1]);
  for (let i = 2; i < points.length; i += 2) c.lineTo(points[i], points[i+1]);
  c.closePath();
  c.fill();
}
export function line(c, ink, width, ...points) {
  c.strokeStyle = ink;
  c.lineWidth = width;
  c.beginPath();
  c.moveTo(points[0], points[1]);
  for (let i = 2; i < points.length; i += 2) c.lineTo(points[i], points[i+1]);
  c.stroke();
}
export function oval(c, ink, x,y,rx,ry=rx,angle=0) {
  c.fillStyle = ink;
  c.beginPath();
  c.ellipse(x,y,rx,ry,angle,0,TAU);
  c.fill();
}
export function band(c,x1,y1,x2,y2,...colors) {
  const grad = c.createLinearGradient(x1,y1,x2,y2);
  colors.forEach((color,i)=>grad.addColorStop(i/(colors.length-1),color));
  return grad;
}
export function glow(c,x,y,r,ink) {
  const grad = c.createRadialGradient(x,y,0,x,y,r);
  if(!grad)return;
  grad.addColorStop(0,ink);
  grad.addColorStop(1,ink.slice(0,7)+'00');
  c.fillStyle=grad;
  c.fillRect(x-r,y-r,r*2,r*2);
}
export function star(c,x,y,r,ink) {
  polygon(c,ink,x,y-r,x+r*.18,y-r*.2,x+r*.72,y,x+r*.18,y+r*.2,x,y+r,x-r*.18,y+r*.2,x-r*.72,y,x-r*.18,y-r*.2);
}
