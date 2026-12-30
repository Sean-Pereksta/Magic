import { boot } from './loader.mjs?v=7';
window.addEventListener('DOMContentLoaded', () => boot(async (roomId,fail) => {
  const {connect}=await import('./firebase-room.mjs?v=7');
  return connect(roomId,fail);
}),{once:true});
