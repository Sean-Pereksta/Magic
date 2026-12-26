/** Modal confirmation for orders with lasting consequences. Dynamic names and
 * terms are plain text. Escape, dismissal and duplicate requests always cancel. */
export function confirmAction(title, message, action, {danger=false,section='Royal orders'}={}) {
  if(document.getElementById('order-confirmation'))return Promise.resolve(false);
  const dialog=document.createElement('dialog');
  dialog.id='order-confirmation';
  dialog.className='small-dialog';
  dialog.setAttribute('aria-labelledby','confirmation-title');
  dialog.setAttribute('aria-describedby','confirmation-message');
  dialog.innerHTML=`<form method="dialog" class="dialog-body">
    <header><i aria-hidden="true"></i><span></span></header>
    <h2 id="confirmation-title"></h2>
    <p id="confirmation-message"></p>
    <footer><button value="cancel" autofocus>Cancel</button><button value="approve"></button></footer>
  </form>`;
  dialog.querySelector('header span').textContent=section;
  dialog.querySelector('h2').textContent=title;
  dialog.querySelector('p').textContent=message;
  const approve=dialog.querySelector('[value="approve"]');
  approve.className=danger?'danger':'primary';
  approve.textContent=action;
  dialog.addEventListener('keydown',event=>event.stopPropagation());
  return new Promise(resolve=>{
    dialog.addEventListener('close',()=>{
      const accepted=dialog.returnValue==='approve';
      dialog.remove();
      resolve(accepted);
    },{once:true});
    document.body.append(dialog);
    dialog.showModal();
  });
}
