import { boot } from './loader.mjs';
window.addEventListener('DOMContentLoaded', () => boot(async (roomId,fail) => {
  const {connect}=await import('./firebase-room.mjs');
  return connect(roomId,fail);
}),{once:true});
