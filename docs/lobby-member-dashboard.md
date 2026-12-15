# Catnmice player accounts

The game hub loads the account controls from `lobby/lobby-core.html`. Guests can browse and launch guest-compatible games. A player signs in by email, verifies the address, then chooses a permanent public name. Display names, avatars, bios and favorites remain editable. Password recovery is available before and after sign-in.

## Release order

Use a maintenance window. A static site deploy alone cannot secure Firestore. Test the sequence in an isolated Firebase project first. The production project for this lobby is `bible-game-246c0`. Compare the deployed rules to this repository before publishing, preserving any newer game rules.

1. Enable Email/Password in Firebase Authentication and retain Anonymous for guest games. Check the authorized domains for www.catnmice.com and catnmice.com. Configure password policy enforcement with a minimum length of 12, email enumeration protection, verification and reset email templates. Check delivery with a test address. The lobby form also checks length.
2. Treat legacy lobby passwords as exposed. Tell players to change reused passwords elsewhere. Never import these passwords into Firebase Auth. Make a restricted backup for recovery, keep it out of Git and limit retention.
3. Using a trusted terminal with Application Default Credentials for the intended project and the repository dependencies installed, run `node server/accounts/prepare-profiles.cjs` for counts only. Pause old profile writers. Deploy the reviewed rules with `firebase deploy --only firestore:rules --project bible-game-246c0 --config firebase.rules.json`. Directory listing and new signups stay closed until preparation completes.
4. With authorization for the permanent credential removal, run `node server/accounts/prepare-profiles.cjs --apply bible-game-246c0`. It removes old password, passwordHash and email fields from top-level user records, reserves existing player names irrespective of case, and clears untrusted chat UID links. It keeps game data and verified bindings in place. Writes use document version checks. Rerun after resolving any conflicts. The final hubConfig/profilesV2 marker opens enrollment and directory queries. Run the dry run again and check for zero remaining credentials.
5. Deploy the updated lobby, root shell and ranked server builds together. Test guest play, sign-in on two devices, verification, recovery, private messages, invite acceptance, sign-out and a ranked match. Keep restrictive rules in place if the web release needs to be rolled back. Never restore plaintext login.
6. To restore an existing profile, have its owner verify their new email and open **Already had a username?** before picking a new name. Independently establish ownership through a trusted channel. The displayed Firebase UID identifies the destination only. From the trusted terminal run `node server/faction-forge/migrate-account.cjs "ExistingName" "FIREBASE_UID" --verified-owner` and have the player select **Check for my linked profile**. Conflicting bindings require manual review. Never accept an old password, URL, local storage value or chat UID as ownership proof.

## Access and privacy

Only the Admin SDK may set the `admin: true` custom claim. The member dashboard requires the claim and password reauthentication. It shows launch activity from the community directory. Public profiles, favorites and recent activity are still readable by authenticated guests. Do not store private attributes in these documents. The dashboard offers no privileged mutation. Messages use the Firebase UID and invitations use the exact bound name.

The existing Faction Forge account and name indexes serve as the shared UID and handle registry. Firestore enforces all four documents of a new registration in one batch. Guests cannot claim names. URLs and `gh.username` remain compatibility hints for older games. Those games need separate review before their results qualify for ranked play. Username-only save writers must use the signed-in owner. Cross-origin games need their own authenticated handoff and must never receive a Firebase token in a URL.

## Integrating a game

- On the same origin, wait for the default Firebase Auth instance to restore its session. Use `playerSession` from `lobby/player-account.mjs` with server document reads as in Quip Clash. Only the ready state has a player name. Never replace an existing sign-in with an anonymous one.
- For a new two-player ladder, import `createRankings` from `game/trash-tactics/rankings.mjs` on a trusted Node server. Supply Admin SDK db and auth objects and a fixed game key matching the lobby registry. Call `identity(idToken)` for each seat. Send tokens only over HTTPS to an allowlisted official service. Derive the ID, roster, result and eligibility on the server before calling `recordResult({id,players,winnerTeam})`. Never expose this method as a direct client result submission. Exclude bots, void games and self-play.
- Each new ladder starts at 1000 and uses K=32 with a 400 point scale. Receipts and both players’ records commit together. Replays return the same receipt and conflicting results fail. The lobby picks up additional ratings in the protected ranked map. Trash Tactics retains its original storage. Faction Forge keeps its own match validation and rating formula. Chess Warlord and Bible Game entries remain game records. Team and free-for-all games need their own authoritative placement logic.

## Checks

Run from the repository root with dependencies installed.

```sh
node --experimental-vm-modules --test lobby/tests/lobby-library.test.cjs lobby/tests/solo-launch.test.cjs lobby/tests/arcade-hub.test.cjs lobby/tests/player-account.test.cjs game/trash-tactics/tests/rankings.test.mjs game/faction-forge/tests/progression.test.cjs
firebase emulators:exec --project demo-arcade --config firebase.rules.json --only firestore "node lobby/tests/player-rules.cjs"
```
