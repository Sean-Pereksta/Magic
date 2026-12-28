# NFL Radio Dial

Entry: `/game/nfl-radio.html`. The app is mobile-first, framework-free, and uses the existing ESPN schedule integration plus browser audio, voice commands, and spoken game updates.

## Using the mobile dial

- Home shows your featured matchup and the sections chosen in Customize. Drag
  the handle or use the up/down buttons. Sections can collapse independently.
- Games lets you view a matchup, follow it for updates or start radio. Manage
  games applies bulk actions and reordering when you save. Other weeks are
  for inspection only and do not replace your current audio or fantasy totals.
- Listen keeps one radio player running across pages. The meter samples a copy
  of the stream when supported and uses a playback indicator otherwise.
  Rotation defaults to manual. Automatic modes require a live, playable
  candidate and give 12 seconds to stay. Stay here snoozes for three minutes.
  Lock broadcast persists. A hidden tab or delayed scores suspend switching.
- Players combines followed games. Save groups by player ID, compare two
  groups, or choose individual announcements. The timeline starts from the first
  reported box score in the session. An unreported statistic stays unknown.
- Settings includes Quick setup, appearance, favorites, scoring and voice.
  Focus opens presets from any screen. Save a named profile to take a snapshot
  of your preferences. Update it explicitly to replace the saved version.
  Profiles live on this device. The voice selection is shared across leagues.
- The microphone in the header opens announcement settings. Choose a frequency,
  change play and alert types, then override individual games as needed.
  Listen has hold-to-talk and a typed command field. Driving mode uses a
  single tap to listen for a command on supported devices. The microphone,
  background playback and downloadable voices depend on browser support.

### Testing from the repository root

Run `node --test game/nfl-radio/*.test.mjs`. With Playwright and Chromium,
run both `node game/nfl-radio/browser-smoke.mjs` and
`node game/nfl-radio/dial-smoke.mjs`. Set CHROMIUM_PATH for a system browser.
These tests mock ESPN, stations and audio. Real-device acceptance should
include audio focus, lock screen, provider availability, microphone permission,
a network interruption, and a downloaded voice.

## Playback contract

`Play` means audio plays inside Catnmice. It must never mean “open a provider page.”

Automatic order:

1. Verified, authorized game-specific feeds from `feeds.json`.
2. Free/no-login public HTTPS station streams discovered from Radio Browser using mapped NFL flagship and alternate station names/call signs.
3. Only after every in-app candidate has failed, show the separate glowing **External options** button.

Provider pages, embeds, logins and subscriptions are not automatic playback. iHeartRadio/Audacy/TuneIn pages are not classified as an in-app success merely because an iframe or page loads. The main Play button never calls `window.open()`.

## Free station discovery

`station-discovery.mjs` contains search aliases for all 32 NFL teams. It searches the public Radio Browser API for each mapped alias and keeps only candidates that:

- were most recently marked online by the directory;
- expose an HTTPS resolved stream URL;
- do not report an SSL error;
- report a browser-oriented audio codec such as MP3/AAC/OGG/Opus.

Results are deduplicated by resolved stream URL and ordered by name match, directory votes, bitrate and codec preference. The browser audio element is still the final authority: if a candidate errors, stalls or times out, `RadioPlayer` advances to the next in-app stream.

A healthy station stream is **not** proof that an NFL game is available on that internet stream. Stations and leagues may substitute programming or apply local-market, blackout, schedule or rights restrictions. The app labels public directory streams as station streams, not verified game audio.

No protected provider URLs, subscriber sessions, credentials, geo bypasses or DRM workarounds are used.

## Single-tap behavior

Adding a game to the rotation starts warming both teams’ free station searches so likely candidates are already cached before the user presses Start or switches broadcasts. If discovery is still needed after a selection, the app searches the remaining in-app candidates and does not surface external options until that search has completed and the audio queue is exhausted.

## External options

External destinations remain available as a last resort, but only through the glowing **External options** button that appears after in-app exhaustion. Opening one is always a separate, explicit user action. This section can include official free provider pages as well as authenticated SiriusXM/NFL+ options.

## Verified game feeds

`feeds.json` remains the higher-confidence path for provider-approved game-specific streams. A feed should only be added when the provider has authorized embedding/direct playback and the game/time window is explicit:

```json
{
  "id": "provider-station-id",
  "name": "Station display name",
  "team": "DET",
  "kind": "flagship",
  "language": "en",
  "access": "direct",
  "authorized": true,
  "gameAudio": true,
  "gameIds": ["ESPN_GAME_ID"],
  "streamUrl": "https://PROVIDER_APPROVED_AUDIO_URL",
  "sourceUrl": "https://PROVIDER_AUTHORIZATION_SOURCE",
  "verifiedAt": "ISO_TIMESTAMP",
  "availableFrom": "ISO_TIMESTAMP",
  "availableUntil": "ISO_TIMESTAMP"
}
```

## Validation

Run:

```bash
node --test game/nfl-radio/core.test.mjs game/nfl-radio/providers.test.mjs game/nfl-radio/station-discovery.test.mjs game/nfl-radio/game-updates.test.mjs
node --check game/nfl-radio/app-v2.mjs
node --check game/nfl-radio/station-discovery.mjs
```

Live stream availability is inherently time-dependent and should still be smoke-tested on the target mobile browser. The regression tests validate resolver ordering/filtering and player behavior, not broadcast rights or whether a specific station is carrying a specific game at test time.

## Personalized live companion

The current-game card and transcript follow a monitored game; use the game selector to inspect another game in your rotation. Switching radio games also switches that view. Radio routing, public stream discovery, in-app fallback order, media controls, and station preferences remain in `app-v2.mjs` / `RadioPlayer`.

- **Every Play**, **Touchdowns**, and **Selected Players** control new play calls. Tap a mode to enable speech, or use **Voice on** to pause announcements while the transcript keeps updating. The first snapshot loads history silently.
- **Selected Players** opens the searchable rosters for both teams. Selections are stored per game. Athlete IDs cover all participant roles; unique full/abbreviated names cover play records with no participant IDs. Ambiguous initials are never guessed.
- **Voice & alerts** contains the device voice selector, Normal/Excited style, player picker, radio ducking, current-radio-game inclusion, and periodic score settings. Automatic uses a local Google US English voice when offered and otherwise lets the phone choose its default for en-US. An explicit device voice selection takes precedence. Browser voice labels vary by phone.
- Automatic score summaries remain separate from play filters. Set their interval to **0** for play calls only. Detailed game updates use the same formatter and voice queue; when live play calls are enabled, automatic detailed recaps omit duplicate play details. Manual replay remains available.
- `play-formatter.mjs` rewrites supported passes, runs, sacks, and kicks from explicit ESPN facts. Penalties, reviews, return/fumble sequences, missed/blocked kicks, and unfamiliar forms keep a cleaned version of their original detail. It never infers the previous play's team from the next possession.
- `play-tracker.mjs` combines ESPN drive history with the scoreboard last play, sorts plays, and deduplicates by ESPN play ID across polls and corrected/replayed snapshots. Corrections update the transcript without another announcement. Each game retains 60 visible plays; seen IDs last for the monitored session so scrolling history out cannot cause replay.
- Scoreboard polling remains every five seconds. Drive history is fetched when the latest play changes or at least every 30 seconds, with request overlap prevented. Rosters are cached for an hour with bounded retry delays. Unchanged plays reuse their formatting. An unavailable summary falls back to the latest scoreboard play and explicitly shows reduced coverage; a connection interruption preserves the transcript and retries.
- Voice commands now settle cancellation through the shared speech queue. Microphone capture suspends announcements, and ending/canceling speech restores the radio's previous volume. Selecting a new station while ducked continues using the existing audio bridge.

### Companion validation

```bash
node --test game/nfl-radio/*.test.mjs
node game/nfl-radio/browser-smoke.mjs
```

The browser smoke script requires Playwright and an installed Chromium (`CHROMIUM_PATH` can point to a browser executable). It uses controlled ESPN, roster, station, speech, and audio fixtures; it checks mobile/desktop overflow, saved selections, speech/transcript consistency, mode changes, radio controls, ducking/restoration, and network recovery. Real voice quality, pronunciation, mobile background scheduling, and current station carriage still require listening on the target device.

## College football

The top league links open the same app with `?league=nfl` or `?league=college`.
Navigation stops existing audio and polling. NFL storage keys remain unchanged;
college rotations, station preferences, schedule caches and announcement settings
use `college-dial`. The device voice selection is shared.

College schedules explicitly request ESPN's full FBS slate (`groups=80&limit=1000`),
including unranked matchups. “Top 25 teams” checks either competitor's ESPN
`curatedRank.current` for 1–25; missing ranks and 99 are unranked. Filtering the
chooser never removes a saved rotation entry. Summary and roster calls use the
college-football endpoint, with the existing play formatter and player controls.

`college-stations.mjs` contains official-source radio search mappings for nine
schools, with source URLs for maintenance. Other schools search the public radio
directory by school/team name. Discovery is best effort, not complete station
coverage or verified game carriage. No college selection uses NFL provider links.
Add further official call-sign mappings there as coverage expands.

Validation: `node --test game/nfl-radio/*.test.mjs`.

## Standalone play calls

In Android Chrome, the Catnmice lobby opens NFL Radio in the main tab. Tap
the Radio Dial wordmark to return to the lobby. On Listen, tap Every Play
with the radio off. The enabling tap speaks a short confirmation using
native text-to-speech without starting a second audio stream. If no games are followed, the displayed
current-week game is followed automatically. The initial history stays silent
and new matching plays are spoken. The radio volume slider affects only stations.

**Listen → Play log** merges the latest 60 plays per followed game and applies
the same game, player and play-type filters as the announcer. The first
snapshot stays available for replay. Each new call uses the words in its
row, including any ESPN correction received before playback. Tap a row's
play button to replay it, or the stop button to interrupt it. The list
highlights the current call and keeps your place when reading older plays.

**Test voice** plays “Sound check. First down and ten.” without needing game
data. Testing with voice volume at zero restores announcer volume. A missing,
failed or stalled browser voice triggers a second speech path for the same
call. The bundled US English Pico worker loads on demand and sends PCM to
Web Audio, independent of radio volume. The queue uses it for later calls
in the same session. The optional neural voice download is separate.

Browsers cannot tell whether the user heard a device utterance. If the browser
reports a successful call but stays silent, **Use backup voice** switches to
Pico and tests it. **Use browser voice** retries automatic selection. These
explicit choices persist. Both preserve interrupted live calls.

## Voice recovery and rotation fields

Game Center provides Overview, Plays, Stats, Drives and Fields.
Fields renders one responsive SVG field per monitored game using the existing poller.
Switching display modes preserves radio, play ingestion and spoken announcements.
The view choice persists per league. Run paths are straight; completed pass paths
are schematic curves. Coordinates come from ESPN possession-relative distances or
named yard-line spots, never an invented starting location or player-tracking data.
Missing positions remain unavailable. Delayed data is labeled. Home attacks right
and away attacks left in this fixed schematic (not actual stadium direction).

Except for Brief, calls normally lead with the play's starting down and distance, including goal-to-go.
Browser speech retains utterances and queues calls FIFO. A failed named voice retries with the browser default. If the browser cannot speak, the app tries the backup voice. If all playback paths fail, the app retains the backlog and shows Resume voice. Tapping resumes in order. Ordinary queued calls expire after 45 seconds and important plays after 90 seconds. Microphone interruptions
retain the current call. Queued ESPN wording corrections are read when their turn
arrives rather than silently dropping the call. Existing mode/player filters and
intentional voice disabling still apply; historical backfill is not auto-narrated.
Recovery may repeat part of an interrupted call because the browser does not expose
a reliable resume offset. Background audio still depends on the device/browser.

Tests cover FIFO, blocked/stalled speech, late callbacks, corrections, microphone
interruptions, down-distance speech, field orientation, possession changes, missing
coordinates, and pass/run handling. Browser smoke includes visual layouts, view
persistence and a three-play backlog while changing tabs.

## Game-center player stats and fantasy estimates

Choose Stats from a field card to inspect players without changing stations. It shows
passing/rushing/receiving leaders (including ties), all QB/RB/FB/WR/TE roster
players, position filters, and expandable full ESPN offensive stat categories.
The Standard, Half PPR, PPR or Custom choice is saved per league. Player rows show the fantasy points
breakdown and the exact scoring assumptions. These are estimates, excluding
2-point conversions and league-specific bonuses, kicking and defense. Unreported
stats are shown as a dash; roster-only players are not presented as having scored
zero. Totals come from the existing cached game summary requests, never from
summing the limited play history. Corrections replace the totals.

Play cards and Visual cards show identified receivers' reception/yardage totals,
runners' rushing totals, and passers' passing totals in a small footer. They are
explicitly **latest game totals**, not historical totals at the time of that play.
The stats panel timestamps its snapshot and marks cached data when fetches fail.

## Optional free natural voice

Voice & alerts → Download / enable natural voice loads Kokoro.js 1.2.1 (Apache-2.0)
and the Kokoro-82M v1.0 q8 ONNX model in a same-origin module worker. Heart and
Fenrir are selectable. No account, API key, backend or special installation is
required; the initial model/runtime download may exceed 100 MB and needs network
access to jsDelivr and Hugging Face. Source: https://github.com/hexgrad/kokoro/tree/main/kokoro.js

Device voice stays the default. Loading is explicit on each page session (browser
HTTP/model caching can reuse downloads). Inference runs off the UI thread and
uses the existing FIFO speech queue, radio ducking, cancellation and recovery.
If the model is unavailable, the audio context is blocked, or generation exceeds
8 seconds, the same announcement falls back to device voice when available. The download times
out after three minutes. Natural voice runs locally; no play text is submitted
to a hosted TTS service. Performance and sound quality depend on the device.

Validation: `node --test game/nfl-radio/*.test.mjs` and
`node game/nfl-radio/browser-smoke.mjs` (Playwright/Chromium required). The browser
fixture covers stats navigation, scoring switches, filters, responsive layout,
latest-total footers and a failed optional voice download, alongside radio and
voice-queue regressions.

## Android and saved fantasy lists

Choose **Android APK** on the NFL Radio Dial card in the Catnmice lobby, or
open /game/nfl-radio.html and choose **Download APK** on Home or Settings.
Choose **Listen** on the card to keep using the web version. On Android 9+ with an up-to-date Android System WebView,
open NFL-Radio.apk to install. Live play calls and stations need internet.
The app and the website keep separate local settings. Updates signed with the
same key keep the app's profiles and groups.

1. Follow games in Games. In Players use **+ Group** to name each roster and
   add players with the plus buttons.
2. Go to Listen, select one or more fantasy lists and tap **Hear lists only**.
   It follows current matchups by saved team and includes each player ID once.
   If a player changes teams, follow the new game in Games. Muted games and
   the option to skip the on-air game are respected. This mode silences
   unrelated picks, game alerts, scheduled scores and automatic recaps.
3. Say or type “Play lists Starters and Bench” using your own group names.
   Change the checked lists during playback, or select Every Play to leave
   list-only mode. A station has its own controls. Use Announcer only for
   calls without a station underneath.
4. Listen → Choose voice opens the device voices, commentary styles and tuning.
   Test voice works without a live game. Android requests microphone access
   when you use hold-to-talk. Typed commands need no microphone permission.
5. Use Stop in the media notification to end playback. It disables automatic
   recaps and live calls and cancels pending speech, including any recap still
   loading. Your saved groups and preferred recap interval remain. A session ends after
   12 hours at most. Play calls alone also stop after the tracked slate ends.

The app checks the scoreboard every five seconds during listening. That interval
does not include upstream reporting or network delays. It skips initial history
and tries the newest scoreboard play if drive detail runs late. Spoken play calls
come from reported game data. Station programming remains broadcaster controlled.

Settings also offers NFL-Radio-API.zip. See API.md for the standalone JS client
and the optional loopback HTTP service for games, summaries and team rosters.
With Node 22+, extract the ZIP and run `node api/local.mjs` in the extracted folder.
Rebuild that archive with game/nfl-radio/package-api.sh.

### Building and testing the APK

The service owns the bundled interface and shared JS play tracker, network
requests for live play calls, foreground media session, clock, station player,
Android speech synthesis and microphone commands. The interface loads from a
private origin in the APK. Browser-only fallback speech and optional neural
voices remain available. Only local assets can load as the main document.

From the repo root, set ANDROID_HOME to an SDK with platform 35 and build tools
36.1.0. Use a JDK 17+ and zip, then run android/nfl-radio/build.sh. With no
signing configuration it writes work/NFL-Radio-unsigned.apk. For an update,
increment versionCode and set RADIO_KEYSTORE and RADIO_PASS_FILE to absolute
paths outside the repository for the existing radio alias. Do not check in the
keystore or its password. The script verifies the signed APK and its alignment
before replacing the download in game/nfl-radio.

Run the unit and browser tests above. To test the adapter against the packaged
assets, unzip the APK to a new temporary folder and set RADIO_ASSETS to its
assets subdirectory when running node game/nfl-radio/android-smoke.mjs.
That test simulates device callbacks. On an Android device, also check a live
game with the screen locked, Bluetooth disconnection, notification Stop,
an incoming call, microphone permissions, and switching from Wi-Fi to cellular.
