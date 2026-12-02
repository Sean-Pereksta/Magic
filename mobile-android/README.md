# CatnMice Launcher for Android

Install `distribution/CatnMice-Launcher.apk` on Android 8.0 or later. To upgrade an existing launcher, open the new APK on the same device and choose **Update**. The package name, signing certificate and per-game storage origins carry forward from version 1.0.0.

## Game library

Version 1.2.0 lists 75 games and editions from Magic and Truth. Search by title or control type, or use the **Offline packs**, **Online play** and **Installed games only** filters. Games play full-screen inside the launcher. Android Back returns to the library.

| Available in 1.2.0 | How to play |
| --- | --- |
| 12 included packs | Tap **Install**, then **Play**. The first install works offline. |
| 28 additional downloadable packs | Tap **Download** while connected. The game becomes available offline after installation. |
| 35 online-only entries | Tap **Play online**. Internet access is required. |

There are 74 online editions in total. A game that supports both installed and online play appears once. Controls vary by title. For example, Acorn Rally supports touch steering, Cinder Relay has touch twin sticks, and Academy Standards requires an external mouse and keyboard. Look under **Updates** for a new launcher APK. **Refresh games** checks the pack feed. Installing a newer pack switches the active files after checksum verification and keeps the game's storage origin.

## Play together

- Open **Host & Play** to start a Lantern Relay room on the phone, then allow notifications. A friend on the same Wi-Fi can paste the invitation under **Lobbies**. The persistent notification shows the room status and includes **Stop Server**.
- Open **Lobbies** to join an existing CatnMice PC Server Manager room. The game opens in the launcher.
- To share a phone room over the internet, run the **Copy tunnel command for PC** command on a computer on the same Wi-Fi. Paste the public HTTPS address into **Connect a Cloudflare Tunnel**. The app checks that it reaches the running phone room. The phone hosts the game and the computer runs the tunnel.
- Sharing a direct invitation works independently of the public directory. Public Lantern Relay listing requires the matching managed-server client and Firestore rules to be deployed.

## Build and update

Use JDK 17, Android SDK 35 and Gradle 8.9. In this folder run `gradle :app:assembleRelease`. The pack index is `distribution/catalog.json`. The build embeds the ZIPs selected in `distribution/bundled-packs.json`. Online entries live in `distribution/catalog-online.json`.

To rebuild from source, first use `tools/build_catalog.py` for the original five games. Save that catalog as the base input. Use `tools/build_magic_packs.py` for additional Magic games and `tools/build_truth_packs.py` for Truth games. Each builder accepts `--help` and emits a JSON fragment. Merge them with `tools/expand_catalog.py --base BASE.json --add MAGIC.json TRUTH.json`. Supply `--built BUILT.json` to take archive sizes and checksums from the production pack build. Run `tools/build-online-catalog.mjs` to regenerate the online entries. The game packs for 1.2.0 use the Magic Hub release `catnmice-hub-68-4b9cb565` and Truth commit `5f76c6a3f5231b2d5b719680cb3c6f87c1cb0dbe`.

For the next release, increment the Android version code above 3. Sign package `com.catnmice.launcher` with the existing release key. `tools/Sign-Launcher.ps1` takes the unsigned APK, Android apksigner.jar, private signing directory and output APK. Publish the verified APK, version descriptor, pack index and changed packs together on `codex/catnmice-android-v1-package`.

## Hosting acceptance test

For two clean test devices on the same Wi-Fi, build debug fixtures signed with the same test key and increasing version codes. The harness exercises host and guest activity, backgrounding, screen lock, notification stop and upgrade persistence.

```sh
python -m pip install websocket-client==1.8.0
python tests/android_acceptance.py --base-apk base.apk --update-apk update.apk --host-serial HOST --guest-serial GUEST --lan --report result.json
```

