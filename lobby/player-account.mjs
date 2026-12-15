// No username hints, saved display names or URL parameters participate in authentication.
// Mirrors freshAccount in firestore.rules. An existing name also has a
// case-insensitive reservation, checked atomically by Firestore at commit.
export function handleError(name) {
  if (typeof name !== 'string' || !/^[A-Za-z][A-Za-z0-9_]{2,23}$/.test(name))
    return 'Start with a letter. Use 3–24 letters, numbers or underscores, without spaces.';
  if (/^(admin|administrator|guest|system|support|catnmice|moderator|sean)$/i.test(name))
    return 'That player name is reserved. Choose a different name or open “Already had a username?” to recover a previous profile.';
  return '';
}
export const validHandle = name => !handleError(name);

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
    case 'auth/missing-password': case 'auth/weak-password': case 'auth/password-does-not-meet-requirements':
      return 'Use a new password with at least 12 characters, then enter it again to confirm.';
    case 'auth/email-already-in-use': return 'Try Sign in with this email to finish setup, or use the password reset option.';
    case 'auth/user-token-expired': case 'auth/invalid-user-token': case 'unauthenticated':
      return 'Your session expired. Sign out and sign back in to continue setup.';
    case 'auth/quota-exceeded': return 'The email limit has been reached. Wait before trying again.';
    case 'auth/invalid-login-credentials': case 'auth/invalid-credential': case 'auth/wrong-password': case 'auth/user-not-found':
      return 'Check your email and password, or request a reset.';
    case 'permission-denied': return 'Could not access this profile. Sign in again and check that your email is verified.';
    default: return 'Could not finish account setup. Try again or contact the site operator.';
  }
}
