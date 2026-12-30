import { boot } from './loader.mjs?v=10';
window.addEventListener('DOMContentLoaded', () => boot(async (roomId,fail) => {
  const {connect}=await import('./firebase-room.mjs?v=10');
  return connect(roomId,fail);
}),{once:true});
