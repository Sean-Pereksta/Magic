# Catnmice player accounts

The game hub loads the account controls from `lobby/lobby-core.html`. Guests can browse and launch guest-compatible games. A player signs in by email, verifies the address, then chooses a permanent public name. Display names, avatars, bios and favorites remain editable. Password recovery is available before and after sign-in.

## Production release

Verified enrollment was enabled on December 15, 2026. Do not rerun first-time migration as a normal deployment step. Confirm the active release before making changes. Production keeps custom game-specific rules that differ from the repository. The tested rules published for this release have SHA-256 `9a8946313effc483d1c19a0ef68dbf567d1b368864d70dcac32001445c2a0e62`. They factor repeated references to the current UID and the old and new documents into helpers to fit the compiled-size limit. The emulator suite in `lobby/tests/player-rules.cjs` passed against that file.

For future updates, fetch the current active rules, review the intended changes against them, and run the emulator on that exact candidate. Never publish the raw repository file over the custom release. Verify the release hash after publishing. The rules compiler's test endpoint can succeed even if publication rejects a file for its compiled size.

## First-time release order

Use a maintenance window. A static site deploy alone cannot secure Firestore. Test the sequence in an isolated Firebase project first. The production project for this lobby is `bible-game-246c0`. Compare the deployed rules to this repository before publishing, preserving any newer game rules.

1. Enable Email/Password in Firebase Authentication and retain Anonymous for guest games. Check the authorized domains for www.catnmice.com and catnmice.com. Configure password policy enforcement with a minimum length of 12, email enumeration protection, verification and reset email templates. Check delivery with a test address. The lobby form also checks length.
2. Treat legacy lobby passwords as exposed. Tell players to change reused passwords elsewhere. Never import these passwords into Firebase Auth. Make a restricted backup for recovery, keep it out of Git and limit retention.
3. Using a trusted terminal with Application Default Credentials for the intended project and the repository dependencies installed, run `node server/accounts/prepare-profiles.cjs` for counts only. Pause old profile writers. From a staging directory containing only the reviewed merged rules and matching configuration, deploy with `firebase deploy --only firestore:rules --project bible-game-246c0 --config firebase.rules.json`. Directory listing and new signups stay closed until preparation completes.
4. With authorization for the permanent credential removal, run `node server/accounts/prepare-profiles.cjs --apply bible-game-246c0`. It removes old password, passwordHash and email fields from top-level user records, reserves existing player names irrespective of case, and clears untrusted chat UID links. It keeps game data and verified bindings in place. Writes use document version checks. Rerun after resolving any conflicts. The final hubConfig/profilesV2 marker opens enrollment and directory queries. Run the dry run again and check for zero remaining credentials.
5. Deploy the updated lobby, root shell and ranked server builds together. The official hub service needs the matching Magic checkout, including `lobby/rating-modes.mjs` and `server/accounts`. Confirm /v1/ratings returns verified season data and /v1/community accepts only an authenticated player from the official site. Test guest play, sign-in on two devices, verification, recovery, private messages, invite acceptance, sign-out and a ranked match. Keep restrictive rules in place if the web release needs to be rolled back. Never restore plaintext login.
6. To restore an existing profile, have its owner verify their new email and open **Already had a username?** before picking a new name. Independently establish ownership through a trusted channel. The displayed Firebase UID identifies the destination only. From the trusted terminal run `node server/faction-forge/migrate-account.cjs "ExistingName" "FIREBASE_UID" --verified-owner` and have the player select **Check for my linked profile**. Conflicting bindings require manual review. Never accept an old password, URL, local storage value or chat UID as ownership proof.

## Access and privacy

Only the Admin SDK may set the `admin: true` custom claim. The member dashboard requires the claim and password reauthentication. It shows launch activity from the community directory. Public profiles, favorites and recent activity are still readable by authenticated guests. Do not store private attributes in these documents. The dashboard offers no privileged mutation. Messages use the Firebase UID and invitations use the exact bound name.

The existing Faction Forge account and name indexes serve as the shared UID and handle registry. Firestore enforces all four documents of a new registration in one batch. Guests cannot claim names. URLs and `gh.username` remain compatibility hints for older games. Those games need separate review before their results qualify for ranked play. Username-only save writers must use the signed-in owner. Cross-origin games need their own authenticated handoff and must never receive a Firebase token in a URL.

## Online profiles and scoring

The roster policy lives in `lobby/rating-modes.mjs`. Use the final lobby catalog after the loader has inserted all games. Player profiles and public profiles list every multiplayer title. Online launches write only the verified name, UID, game key, activity type and server timestamp to `hubGameAccounts/{name}/games/{key}`. External activity means the user opened a game. The hub never transfers a Firebase ID token to that game. A live-room display name is a convenience only.

| Mode | Result policy |
| --- | --- |
| Official | Trash Tactics retains its dedicated ranking. Cat & Mouse and Bannerlands use verified seasonal results from the official hub service. |
| Hosted | Joining a competitive lobby registers the caller's own seat. Open Match confirmations on the personal profile after playing. Everyone must approve the exact same roster, places and optional teams. TurnCraft and Quip Clash also check the recorded final result. Faction Forge only accepts two verified human seats in an explicitly ranked lobby. Its historic Elo remains a separate game record. |
| Match code | For standalone rooms, start one shared code in the personal profile and have every human participant join it before play. The same confirmation rules apply. The code does not sign anyone in to another site. |
| Activity | Cooperative games and persistent worlds without a competitive outcome record activity only. |

Player-confirmed ratings are separate from server-validated results. They cannot prevent collusion, prove that an external game ran, or automatically detect a bot in an external game. Never enter a solo, guest or bot match. A disagreement voids the match. The review window is 48 hours. Private reviews are limited to the 32 most recent enrollments. Only the authenticated gateway stores rosters, votes and receipts. Replaying the last vote cannot apply the Elo change twice. A failed settlement can resume from the same immutable result when a participant opens the inbox.

The pre-release migration moves any old client-supplied `ranked` map to the restricted `hubLegacyRatings` collection. Official game-specific records and personal saves keep their paths. Check any legacy Gridbound saves whose lowercase name differs from the verified handle before manually linking them. Crownlands keeps a separate character login.

Preserve the `hubGameAccounts` match, verified roster helpers and lobby write conditions in future releases. Check that `hubLegacyRatings`, `hubConfirmedMatches`, `hubMatchIndex`, `rankedLadders` and all receipt collections deny client access.

## Integrating a game

- On the same origin, wait for the default Firebase Auth instance to restore its session. Use `playerSession` from `lobby/player-account.mjs` with server document reads as in Quip Clash. Only the ready state has a player name. Never replace an existing sign-in with an anonymous one.
- For a new authoritative ladder, call `createRankings({db,auth}).identity(idToken)` for each seat on the trusted server. Send tokens only over HTTPS to an allowlisted official service. Supply the canonical lowercase game key and call `settleMatch({db,game,id,players,completedAt})` in `server/accounts/settle.mjs`. Derive the stable ID, time, eligibility and every player's UID, username, one-based place and optional shared team ID from the authoritative game. Exclude bots, void games and self-play. Never expose a client endpoint that accepts a claimed winner.
- Each new ladder starts at 1000 and uses K=32 with a 400 point scale. Teams use their mean Elo and compare against each opposing team. Ties score half. Ratings and the receipt commit together. A ladder's source is fixed by its first settlement. Moving a community game to authoritative play requires an explicit season transition. Personal game records for Chess Warlord, Bible Game and TurnCraft stay separate from confirmed Elo.

## Standalone match confirmations

Production uses `https://catnmice-community-959619818996.us-central1.run.app/v1/community`. The Cloud Run service `catnmice-community` in `us-central1` uses request-based billing, 0 minimum and 2 maximum instances, 1 vCPU, 512 MiB and concurrency 16. These settings limit scale. They do not cap spending. The custom runtime role includes `datastore.databases.get`, `datastore.entities.get`, `datastore.entities.create`, `datastore.entities.update` and `firebaseauth.users.get`. Keep authentication and roster validation in the server since privileged database writes bypass client rules.

The player-confirmed ladders can run separately from the seasonal game engines. Run `node server/accounts/bundle-gateway.mjs` to produce a clean directory containing the six application modules and package manifest. Install the dependencies in that directory with `npm install --omit=dev --ignore-scripts`. Run `npm start` behind HTTPS using the dedicated runtime identity and application default credentials. Never package service account keys or environment files. The gateway reads `PORT` and exposes `GET /v1/health` and `POST /v1/community`. A working health check indicates a running process. Verify account binding and an actual vote separately.

Keep the public HTTPS endpoint pinned in `lobby/online-account.mjs`. Do not accept endpoints from query parameters or room owners. Requests require the official site origin, a current verified ID token, and the exact bound account name. The standalone service and the original host use the same Firestore receipts. Only Cat & Mouse and Bannerlands require the separate seasonal service for their standings.

## Checks

Run from the repository root with dependencies installed.

```sh
node --experimental-vm-modules --test lobby/tests/lobby-library.test.cjs lobby/tests/solo-launch.test.cjs lobby/tests/arcade-hub.test.cjs lobby/tests/player-account.test.cjs game/trash-tactics/tests/rankings.test.mjs game/faction-forge/tests/progression.test.cjs
firebase emulators:exec --project demo-arcade --config firebase.rules.json --only firestore "node lobby/tests/player-rules.cjs"
node --test lobby/tests/online-account.test.mjs lobby/tests/profile-ratings.test.cjs lobby/tests/match-confirmations.test.mjs server/accounts/settle.test.mjs game/hub-player.test.mjs
node --test server/accounts/gateway.test.mjs
firebase emulators:exec --project demo-arcade --config firebase.rules.json --only firestore "node --test server/accounts/community.emulator.mjs"
```
