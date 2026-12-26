# Cat & Mouse Local Edition preview

## Playing

Install the Windows x64 setup or extract the portable ZIP, then open **Cat & Mouse Local Edition** or **Play Cat Mouse.vbs**. Choose **Singleplayer** for an offline match. The bundled game opens on your computer and stores your settings and progression in your browser.

Use WASD, the arrow keys, or tap the battlefield to walk. Place a wall beside another wall to extend, turn, or branch the line. The placement preview shows which sides will join.

Gather cheese around the mill throughout the match. You can build as many copies of an equipped structure as you can afford and have room for. Ultra Wall is the strongest wall and joins the other wall types.

### Great Hunt maps

Walk close to walls or cross carpet to soften your steps. Stop in a marked hiding place, beside Hidden Storage or under a Canopy to hide automatically. Turn a corner first if a hunter saw you enter. Water clears your freshest tracks. Snow and flour preserve them longer.

Hold Shift to sneak across cracked boards or into a mouse hole in the direction of its arrow. The short arcs show which way nearby hunters face. Hold Space to sprint and walk to recover stamina. On a touchscreen, tap Sneak or Run to change pace and tap a hole while sneaking to slip through it.

A question mark gives you time to break sight. Hit a calling rat with defenses or troops to interrupt its squeak. Nearby listeners check the sound. Scouts, runners and captains must reach a nest to report a specific building. Select a building to see how much the rats know about it. Large industrial districts make more noise.

Rabbit Dens, Flea Nests and Barracks share a single troop limit per mouse. You can have six troops solo, five each with two players and four each with three or four players. Each player can recruit at most one troop every four seconds. A casualty pauses recruitment for at least two seconds. Troops from demolished buildings still count until they leave. The Cat can sweep clustered troops and gets two seconds of resistance after a troop slows it.

Listen for scratching before a wave emerges. Build a wall two to three tiles from an entrance to seal it for 16 seconds. The same nest can be sealed again after 44 seconds.

### Classic Flour Mill

Rats head for the closest reachable structure and spread out as they approach. Sappers still threaten groups of buildings, and Menders heal nearby enemies. The Cat chases mice within reach of an open path and gets faster over the match. Leave room to dodge its marked attacks. Hard adds a tail sweep, and Nightmare adds a charge across the battlefield.

To host, choose **Multiplayer → Host Lobby** and set the room, battlefield, difficulty, seat count, and visibility. A public room appears under **Live Lobbies** in the Arcade after its connection verifies. For an invite-only room, copy the guest invitation and share it with the people you want to play with. Guests can use their regular browser.

Use **Start** when all configured seats are filled and ready, or confirm **Force Start** to include the connected players and fill unfinished loadouts. The server gives players 20 seconds to load before a three-second countdown. A forced start can continue with the players who finish loading, provided the host finishes. Keep the host computer awake and online while playing.

## Hosting help

- If the public connection fails, choose **Retry**. If your connection blocks Cloudflare Tunnel traffic, try a different network or ask its administrator about outbound Cloudflare Tunnel connections. Quick Tunnels are a preview hosting option.
- If the directory is unavailable, copy the guest invitation after the public connection is ready. Join directly with that invitation while the room remains reachable.
- If a browser disconnects during a match, return to the same tab within two minutes to reclaim that seat. If the room filled or started before you joined, return to **Live Lobbies** to choose another room.
- Use **Stop Hosting** to close the room and remove its listing. Closing or minimizing the browser tab leaves the local service running.

## Build and deployment

From this edition's directory on a Windows x64 build machine, run `desktop/package-win-x64.ps1` with Inno Setup 6 installed. The script verifies the pinned Node and cloudflared downloads, includes their licenses and the WebSocket library license, checks that the packaged launcher serves the painted artwork locally, and writes the installer, portable ZIP, and SHA-256 checksums to `dist/`. The GitHub Actions workflow provides the same build as downloadable artifacts. The preview artifacts are unsigned.

Deploy the Cloudflare Worker from `directory/` with Wrangler and a Cloudflare account. Use its HTTPS origin in `directory-config.mjs` for the Arcade and browser game. Set the same origin as the repository variable `CAT_MOUSE_DIRECTORY_URL` for the Windows build, or pass it as `-DirectoryUrl` when packaging. The launcher also accepts `CAT_MOUSE_DIRECTORY_URL` as an environment override.

The directory accepts verified Quick Tunnel origins, retains public records for up to 65 seconds, and renews them from a running host every 20 seconds. For a managed tunnel rollout, set `MANAGED_HOST_SUFFIX` to the approved parent domain and verify the exact origin and WebSocket route before enabling public discovery.
