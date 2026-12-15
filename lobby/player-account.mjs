// No username hints, saved display names or URL parameters participate in authentication.
export const validHandle = name => /^[A-Za-z][A-Za-z0-9_]{2,23}$/.test(name)
  && !/^(admin|administrator|guest|system|support|catnmice|moderator|sean)$/i.test(name);

export function registration(batch, ref, timestamp, user, name) {
  if (!user?.uid || user.isAnonymous || !user.emailVerified || !validHandle(name)) throw Error('Invalid player registration');
  const uid = user.uid;
  const binding = {uid, username:name, verified:true};
  batch.set(ref('factionForgeAccounts',uid), binding);
  batch.set(ref('factionForgeNames',name), binding);
  batch.set(ref('hubHandles',name.toLowerCase()), {username:name});
  batch.set(ref('users',name), {username:name, displayName:name, chatAuthUid:uid, createdAt:timestamp, lastLogin:timestamp});
  return batch.commit();
}

export async function playerSession(user, read) {
  if (!user || user.isAnonymous) return {step:'guest'};
  if (!user.emailVerified) return {step:'verify'};
  const account = await read('factionForgeAccounts',user.uid);
  if (!account) return {step:'handle'};
  if (account.verified !== true || account.uid !== user.uid || !account.username) throw Error('Invalid account');
  const profile = await read('users',account.username);
  if (!profile || profile.chatAuthUid !== user.uid || profile.username !== account.username) throw Error('Invalid binding');
  return {step:'ready', name:account.username, profile};
}

export function accountError(error) {
  switch (error?.code) {
    case 'auth/operation-not-allowed': return 'Email sign-in is unavailable. You can still play as a guest.';
    case 'auth/too-many-requests': return 'Too many attempts. Wait a few minutes and try again.';
    case 'auth/network-request-failed': case 'unavailable': return 'Check your connection and try again.';
    case 'auth/invalid-email': return 'Enter a valid email address.';
    case 'auth/weak-password': case 'auth/password-does-not-meet-requirements': return 'Choose a stronger, unique password.';
    case 'auth/email-already-in-use': return 'Could not create an account. Try signing in or resetting your password.';
    case 'auth/invalid-login-credentials': case 'auth/invalid-credential': case 'auth/wrong-password': case 'auth/user-not-found':
      return 'Check your email and password, or request a reset.';
    case 'permission-denied': return 'That name is reserved or registration is unavailable. Try another name or ask the operator for help.';
    default: return 'Could not finish account setup. Try again or contact the site operator.';
  }
}
