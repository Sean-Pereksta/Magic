# CatnMice Launcher for Android

Install `distribution/CatnMice-Launcher.apk` on Android 8.0 or later. The searchable **Library** lists 75 distinct games. Use **Online play** for the 74 web editions or **Offline packs** for the five installable titles. Four games offer both options. The catalog displays the available information about touch, keyboard and controller support. Games render inside the launcher. Use Android Back to return to the library. **Updates** checks for launcher releases. Install the newer APK over the current app to keep the game packs, settings, and local saves.

## Play together

* **Host & Play** starts Lantern Relay on this phone. Allow notifications, then share its Wi-Fi invitation with another player on the same network. The host plays through loopback. Friends can paste the link under **Lobbies**. The notification shows the running room and offers **Stop Server**.
* **Lobbies** opens the existing CatnMice Live Lobbies directory inside the app. Join there to play games running on a PC Server Manager. The other bundled games can play locally. Orbit Bloom also supports a managed PC room.
* For an internet invitation, forward a Cloudflare Tunnel to the phone's displayed LAN address and port from a machine that can reach the phone. Enter its public HTTPS URL in the launcher. The launcher verifies the endpoint against the running room before sharing it. A private invitation works without a public listing. Optional public Lantern Relay listing requires a compatible trycloudflare.com origin and the matching managed-server rules in this repository. The Android package does not include cloudflared.
* Phone hosting is experimental across Android devices. To check a particular phone, join it from a second device, play from both, switch the host to another app, and lock its screen. The guest should continue moving. Wake the host, resume the same seat, and stop the room using its notification.

## Build and update

Use JDK 17, Android SDK 35, and Gradle 8.9. From this folder run `gradle :app:assembleRelease`. The build embeds the online and offline catalogs and the packs selected by `distribution/bundled-packs.json`. To rebuild packs from the original games, run `python tools/build_catalog.py --source PATH_TO_MAGIC --truth PATH_TO_TRUTH`. Increase a game's catalog version for content changes. Each pack is checked against its catalog SHA-256 before the active install changes.

For a new launcher release, increment the Android version code and name, for example `gradle :app:assembleRelease -PlauncherVersionCode=4 -PlauncherVersionName=1.1.1`. Sign with the original release key for package `com.catnmice.launcher`. Keep private credentials off GitHub. On the Windows account that owns the signer, `tools/Sign-Launcher.ps1` accepts the unsigned APK, the Android build-tools apksigner.jar, the private key directory, and the output APK. Publish the verified APK and matching version descriptor together on the distribution branch `codex/catnmice-android-v1-package`.

The foreground-host acceptance test supports two authorized Android devices. With two debuggable APKs of this package signed by the same test key and with increasing version codes, run:

```sh
python -m pip install websocket-client==1.8.0
python tests/android_acceptance.py --base-apk base.apk --update-apk update.apk --host-serial HOST --guest-serial GUEST --lan --report result.json
```

This acceptance test performs fresh installs on both test devices. Use test devices without launcher saves to keep. It exercises actual clients, the host notification, screen-off play, and reinstall-over-update.
