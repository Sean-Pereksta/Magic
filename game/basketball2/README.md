# Basketball 2

`index.html` is the full game entry point. The legacy `game/Basketball 2.html` URL redirects here so existing lobby links continue to work.

**Rise to Glory** adds a separate franchise campaign, 96 generated recruits, player development, signature abilities and live skills training. See [campaign mechanics, save compatibility and repeatable validation](RISE-TO-GLORY.md).

**Graphics v2** loads the uploaded player, court and arena assets from the existing Cloudflare bucket root, with lighter models and local fallbacks. See [hosting, performance and validation](GRAPHICS-V2.md).

## Two controllers on one court

Choose **Local Two-Player**. Pick **Against each other** or **Same team vs. AI**. Choosing the same team from 1v1 fills a 2v2 lineup. Both 2v2 and 3v3 support co-op. The camera keeps the full play in one view. Cyan follows P1 and gold follows P2, including after switching teammates.

Connect two controllers, press a button on each and click **Use two controllers**. Check the device numbers on the player cards. **Swap controllers** swaps devices while retaining each player's button map. For custom controls, choose **Map buttons** on either card, select **Edit** and press the new button. **Automatic** restores automatic device selection for both players, including keyboard and controller play.

## Win the next pass

In **Quick Play → 3v3 → One player**, select **Three Reads** under Start Game. Three guided possessions highlight the help defender in gold, then you get five attacks and three defensive stops. Look for the screen on your right. If two defenders chase you, hit the roller. If the wing leaves the shooter, pass across the lane. The drill uses your lineup and difficulty. The practice grade is separate from the scoreboard and campaign saves.

- Let go of Sprint early when closing out to brake into a contest. On offense, attack the foot moving the wrong way during a crossover. Stop before shooting to steady the meter. Toggle **Shot tips** in Controls & Settings.
- During long passes defenders track the ball, read possible catches and close out. On Hard and above the team can tag the roller and reserve one interception. On Elite and above two AI defenders can exchange recovery assignments if both routes are safe. The usual catch physics and human controls still apply.
- Teammates read a planted screen for a short roll, seal or pop. Watch for a cutting player calling with one hand and a free teammate presenting both hands. A second pass can beat a closing defense.
- Both rigs show braking steps and planted feet. The built-in arena has a painted key, an arc matching the scoring radius and reacting courtside fans. Hosted environments retain their authored floors. Narrow solo team views widen to keep more of the wings visible.

## Structure

- `styles/main.css` — menus, clean score presentation, tour map, touch controls, and responsive layouts.
- `js/state.js` — game state and data definitions.
- `js/core/settings.js` — persistent controls, simulation/arcade presets, and adaptive quality.
- `js/core/input-manager.js` — shared keyboard, touch, and Web Gamepad action layer.
- `js/core/controller-config.js` — validated, saved per-player controller assignments, button/trigger/combo maps and stick settings.
- `js/core/controller-ui.js` / `styles/controller.css` — controller setup, input capture, manual mappings and live input testing in Controls & Settings.
- `js/campaign/national-tour.js` — cities, rivals, scouting, rewards, saves, XP, and map rendering.
- `js/ui.js` — menus, selection, tour flow, and game startup.
- `js/rendering.js` — arena, players, materials, shot meter, and procedural models.
- `js/input-gameplay.js` — action handling, modern 360-degree movement, game loop, and human control.
- `js/team-play.js` — individual/team membership, authoritative ownership, directional pass flight/interception, control switching, and roster lifecycle.
- `js/player-models.js` — cached GLB loading, isolated skeletons/materials, animation blending, hand/forearm attachment and arm IK; safe generated-player fallback.
- `assets/models/` — original guard/wing/center GLBs, each with 24 joints and 12 movement clips; `tools/build-models.cjs` reproducibly authors them without dependencies.
- `js/ai-reads.js` — deterministic shot, drive, passing-window and safe setup-space assessments with bounded movement prediction.
- `js/ai-coordination.js` — shared rim receiving pockets, weak-side spacing, drive containment, receiver tags and gap help.
- `js/ai-defense.js` — cached team coverage, coordinated switches/recovery, observed match tendencies, and priority-based teammate route avoidance.
- `js/ai.js` — playbooks, opponent decisions, action execution and difficulty behavior.
- `js/equipment-ui.js` — validated per-region outfit selections and controls using the existing match save.
- `js/animation-contact.js` — animation blending, footwork, contests, steals, and body contact.
- `js/ball-physics.js` — dribbles, rim/backboard response, rebounds, bounds, and loose balls.
- `js/scoring.js` — shot outcomes, finishes, physical blocks, possession, and scoring.
- `js/presentation.js` — cameras, minimal HUD, audio, particles, quality application, and utilities.
- `js/core/integrations.js` — controls/settings UI, tutorial, pause flow, and touch presentation.
- `js/bootstrap.js` — startup order.

## Input actions

Every device feeds the same internal actions. Player 1 uses WASD to move, Space to hold/release Shoot, C to Pass, F to Block, G to Steal, and V to switch to an available AI teammate. Player 2 uses IJKL, Enter, Comma, Numpad 2, Numpad 1, and Period. Existing Q/E and U/O skills, sprint, protect, takeover, and controller skill-stick inputs remain available.

The default controller layout uses X / Square to Shoot, A / Cross to Pass, Y / Triangle to Block, B / Circle to Steal, RT / R2 to Sprint, LT / L2 to Protect, LB / L1 for the left skill, and Menu / Options to Pause. RB / R1 switches teammates in team games and performs the right skill in 1v1. Press both stick clicks for Takeover. Switching characters preserves the player's device assignment and custom controls.

Open **Controls & Settings → Controller setup**, connect a controller by USB or pair it through the device's Bluetooth settings, and press a controller button so the browser exposes it. Choose Player 1 or Player 2, then click **Use for Player** on the connected controller or select **Play using → Controller** and choose its device. **Keyboard & touch** excludes controller gameplay, while **Automatic** accepts all available inputs. The choice saves independently for each player. Each controller belongs to one player; an explicit Controller choice takes priority when automatically assigning a single local controller. With both players left on Automatic, the existing solo Player 1 / local Player 2 assignment is preserved. Surviving controllers retain their slots after a disconnect. Player 2 can be configured before starting a local match; the Settings shortcut opens two-player match setup.

Choose an action's **Edit** button, release held controls, then press the desired button, trigger or axis. Every gameplay action can be remapped, including Pause and Takeover; two-input combos and manual selection are also available. Conflicting inputs swap where possible, and any additional action needing a replacement is shown as Unassigned. Movement and skill sticks support separate axis selection, direction reversal, disabling and a radial deadzone. The live tester shows mapped actions and stick movement without affecting gameplay. Settings save separately under `basketball2.controllerSettings.v1`; each player can reset their defaults independently.

Controller settings are available from the main menu and the pause menu. Opening setup, changing play mode/assignments/bindings, disconnecting, losing focus or resuming cancels pending shots and requires held inputs to return to neutral. Configuration and testing cannot shoot, move, pass or resume the match. Controller mode ignores keyboard/touch gameplay and waits for its device after a disconnect; Escape still opens the pause menu. Keyboard mode keeps connected controllers available for configuration and live testing. Controller haptics follow the assigned human player in modes that use that device. Browser device indices and model IDs identify assignments; pairing and the initial device connection remain managed by the operating system and browser.

Mobile uses one movement/facing joystick and two action buttons: Shoot and Pass on offense, Contest and Steal on defense. Pushing the joystick past 82% automatically sprints. Touch opacity, scale, and mirroring remain adjustable. Touch controls stay hidden on desktop until touch input is used.

In team games, **B** requests a screen and **Shift+B** requests a cut. Hold **Alt** for Player 2's request. A call directs available AI support; human teammates retain control. Mobile teammates select actions automatically with the existing two action buttons.

## Match systems

Quick Play supports 1v1, 2v2, and 3v3, with one or two humans. Local team matches can be cooperative or competitive, on one shared court. Teams have distinct blue and coral jerseys/indicators. The National Tour and tutorial remain 1v1; existing tour saves, settings, courts, characters, and cosmetic selections retain their storage keys. Team setup preferences use a separate `basketball2MatchV1` key.

Quick Play opens directly into a team builder. Choose from nine roles, including Shooter, Playmaker, Slasher and Rim Protector, at **60, 70, 80 or 90 OVR**. The 108 role/tier options have calibrated ratings that are used on the court. Classic characters and owned franchise athletes remain available in the same picker. Every slot must be filled, an athlete can appear once per matchup, and each team's total must stay at or below the selected maximum.

**Roll random** replaces both lineups with unique players and uses the full team budget whenever a valid combination exists. If an exact total is impossible, it chooses the strongest valid combination under the limit and shows the remaining OVR. Fresh suggested budgets are 80 for 1v1, 160 for 2v2 and 250 for 3v3; entering a custom maximum preserves it across format changes. Only selected IDs are stored, and exhibition games preserve campaign progression.

The main setup shows the team builder and a **Uniforms** section using the existing jerseys, shoes and equipment colors. Quick Play uniforms apply to every member of that team, including both humans in co-op. Court, difficulty, score and team tactics are in the collapsed **Match settings** section. The picker uses lightweight cards rather than additional animated player previews.

`matchPlayers` holds individual players with immutable IDs, `teamId`, and optional `controllerSlot`. `p1`/`p2` refer to the current controlled characters, so systems must resolve ball ownership by ID rather than assuming those two characters are opponents. `takePossession` grants exactly one player ownership. Passes lead a moving receiver, travel through space, and can be intercepted. `lastTouchPlayerId` controls out-of-bounds possession separately from shot credit.

Gameplay runs at a fixed 60 Hz, with position/rotation interpolation for rendering. The solo camera translates at a fixed court-relative angle and distance. Local multiplayer keeps that orientation and adjusts distance to fit all players, the ball and the basket. AI uses the same movement, stamina, collision, and shooting systems as humans; difficulty changes reaction and tactical decisions. Off-ball roles include spacing, cutting, screens/rolls, assignments/help, and rebounding/outlets.

New matches and rematches keep their three-second opening countdown. Ordinary possession restarts use a one-second ready beat after the existing score/out-of-bounds presentation, reducing repeated downtime while giving both sides a visible reset. Pause still suspends the simulation and inbound timer.

All defenders start at least 3.2 metres from the starting ball handler and keep that gap during the ready countdown in both control styles. Defenders can reposition sideways, but cannot bank inward sprint momentum or queue a swipe for the first live frame. Normal closing movement and steals resume when play starts.

Bots recognize a useful shooting window after settling their feet instead of judging every jumper with their running momentum. They move through collision-checked routes into their own preferred range, rather than waiting outside it for an emergency shot. Developed possessions reach a guarded fallback sooner, while range, pressure, fatigue, superior passes and clear rim runs still guide the choice. A defender closing the window can cancel the stop before the bot starts its shot.

Bots assess the entire route to a finish, including help at the rim and moving defenders. An open rimward drive continues into a short running layup gather; a settled shooting specialist can take a good open jumper instead. A covered paint leads to an open teammate, a clear receiving pocket beside the rim, or a safe lateral/backout setup. Passes are checked again before release so a rotating defender can close the window. A guarded catch is not treated as an open rim feed. The finish owner leaves movement to the gather solver, and defenders continue contesting the gather rather than prematurely chasing a rebound.

Human running finishes retain their layup intent during the same Shoot hold when the player settles inside finishing range. Entering the paint during a hold can establish that intent; leaving range, losing the ball or starting a new charge clears it. Modern and classic movement both yield to an active layup/dunk gather so held directions cannot add a second running motor. Layup touch fades continuously with the hold and defensive pressure. A defender beside or behind a driver applies less close-shot pressure than one holding the rimward lane with active hands. The physical release and collisions decide the basket.

Short layup gathers retain more touch under ordinary coverage, including the same taps used by bots. Shooting has slightly tighter aim dispersion, while smothered finishes still lose touch and spread farther. Strong contests require closer positioning and facing the shooter; raised hands while turned away provide little pressure. Layup contact finishing and aerial control help preserve touch. Jumping and finishing accuracy also add a small, continuous elevation advantage to the visible layup/dunk path. Chase-down blocks require actual palm contact during the middle of an airborne reach; passive trailing hands and incidental side-body overlap cannot erase a gathered finish. A close defender holding the lane, a high hand meeting the exposed ball and well-timed front blocks remain effective.

The shot meter paints the current player's actual early/green/late windows, including signature, movement and contest effects. Its green strip and overlay match release grading; an unchanged window reuses the texture. Contest previews read the current shot rather than a previous fadeaway or step-back.

Blocks require contact between the ball and a visible hand, using the ball radius and a small palm radius rather than a rating-scaled reach halo. The same contact rule applies to layup gathers, released shots and dunks; a protected ball cannot be swatted through the finisher's torso. Real torso/head collisions can still deflect a ball, without awarding a block for hands that never touched it. Block jumps commit takeoff momentum and facing, with a short sprint boost, bounded travel and a landing recovery before the next jump.

After release, both teams use normal run/sprint movement and face their travel direction when chasing the shot or a loose rebound. The former defensive team is no longer held in lateral movement or defensive-shuffle animation by the last shooter's possession ID. Live dribbles, passes and gathers retain the normal defensive movement, and AI box-outs still compete for rebound position.

Within 2.2 meters, a strong finisher can attack a smaller single defender using the actual height, width, finishing skill and defender reach matchup. Equal-sized rim protection, a well-timed airborne block, extra paint help or fatigue can remove that opportunity. These reads change the attempt decision; the existing release height, ball flight and collisions still decide the outcome. A clear pass to a big player sealing a smaller guard is a viable feed even when the catch is not completely unguarded, but actual passing-corridor clearance remains mandatory.

Direct drives compare the quality of the finish with the current jumper and nearby passing options. A committed clear run continues instead of stopping for a similar lateral midrange pass, while a useful rim feed or superior clean three can still win the decision. Help closing the lane triggers a new pass or setup read. Off-ball players prioritize a single useful seal and preserve the handler's driving corridor. Defenders beyond the takeoff point no longer falsely count as bodies occupying an empty lane; real rim protection and rotating help remain threats.

Bots also retain a body-clear shoulder advantage against a defender beside or behind them. Running-gather forecasts advance both attacker and defender using visible velocity; projecting only the chaser created false front coverage and made drivers give up their angle. A side/trailing body is discounted only when it cannot cross ahead of the actual route. Front bodies, rotating help, rim anchors and active timed blocks still close the opportunity; collision and scoring execution remain shared with humans.

Jumper decisions include the shooter's range, pressure, fatigue and foot speed. Reads use the court's actual three-point arc and give a modest value advantage to a clean, in-range three; deep or covered threes receive no advantage. Passing compares the teammate's catch-and-shoot value with the handler's current look. AI passes preserve the intended receiver after the passer visibly turns, using the same pass flight and interception physics as human passes.

Each difficulty has separate court vision, stable spatial read error, bounded velocity look-ahead, pass advantage, drive commitment and decision time settings. Harder levels identify smaller openings sooner, coordinate one dump-off receiver with spaced outlets, contain projected drives, tag rim cutters and deny likely catches. Expert weak-side help shows in a beaten driving gap while preserving the existing two-player trap limit. Player speed, jumping, stamina and jumper timing variation remain shared across difficulty levels.

Each team can choose **Motion**, **Pick & Roll**, **Pick & Pop**, **Drive & Kick**, **Isolation**, **Give & Go**, **Post Up**, or **Fast Break** in Quick Play. **Balanced** selects actions from the lineup's chemistry and current defense. Plays have separate setup/action/recovery stages: screen actions wait for the screener, pop actions seek an outside catch, isolation clears space, post actions find a size matchup, and transition opportunities lead faster runners. Blocked cuts change route; stalled actions reset. These are small-team actions for 2v2/3v3. Human teammates retain control and AI teammates respond to the human handler.

Profiles identify playmakers, sharpshooters, slashers, interior players, defenders and all-rounders. Decisions still use actual shooting, handling, finishing, size, stamina and passing ratings. Complementary AI roster choices support the selected offense. The director compares passes with the handler's shot/drive, checks both lane and catch pressure, remembers recent exchanges, and revalidates purpose before release. Give-and-go returns require a developed cut; a safe pass alone does not justify a repetitive return. Passing error uses the same deterministic flight physics with rating, movement, pressure and fatigue effects for humans and bots.

Player assignments and earned signature ranks also guide those reads. A shooter spaces for outside catches and prefers an open, in-range three to a long drive for two; Catch & Shoot, Corner Specialist and Quick Release strengthen that catch-and-shoot intent. A covered or off-balance catch still needs a new angle or pass, and a nearby open finish remains an option. Interior players establish seals and backdowns, then finish or find an outlet when help commits. Playmakers look for advantageous catches and cuts, slashers attack available lanes, and defensive assignments influence matchups. These are preferences among real opportunities, rather than forced actions or guaranteed baskets.

Defenders maintain separate matchups and distinct target reservations. Higher settings cache a shared coverage plan with an on-ball defender, basket-side help, receiver tags/denial, and recovery assignments. Mobile defenders can switch real matchups on a planted screen; a slower big drops while the guard navigates it. A beaten defender hands off only after a teammate reaches the ball, then recovers to that teammate's opponent. Priority-based route steering forecasts nearby teammate movement before the shared acceleration/collision solver runs. It yields and changes routes without teleporting bodies. Situational traps retain the two-defender limit, respect open rim threats and human help, and release on a pass, escape or timeout with recovery cooldown.

Match-local adaptation observes movement, released passes and shots. Repeated drive direction can shade containment on higher settings, with bounded anticipation and decaying recent observations. A change of direction or passing counter remains available. The memory resets on a new match. Difficulty changes tactical reaction, read quality, coordination and action choice; it does not raise player movement, jumping, shooting accuracy or interception reach.

Several recent scoring cuts or drives also teach the defense which lane is paying off. Defenders then reserve a little more space toward the rim and the successful lane, using ordinary movement to arrive earlier. This works on normal difficulty as well as coordinated higher-level coverage. Missed attempts and off-ball feints do not reinforce the scoring pattern; successful counters and time reduce old confidence, and a new match clears it.

The menu uses rendered artwork from the graphics pack with live HTML controls and native SVG mode/tactic diagrams. The earlier illustrated artwork remains in `assets/menu-hero.webp`; see `assets/README.md` for its provenance. Graphics v2 replaces the court, arena, hoop and player visuals with authored GLBs; the generated environment remains an outage fallback. Players retain run/sprint, shuffle/pivot, jump-shot, layup/dunk, pass/catch, block and crossover animation selection. Role-aware poses make screens, cuts, rolls, closeouts and catches readable using the existing rig. The loader shares mesh buffers while each athlete has independent bones, animation and materials. Assets load during the menu from `https://pub-b956b47cfcfd467d9f678959c08a5781.r2.dev/`, with bundled low-detail GLBs if the host is unavailable; generated players remain available if both sources fail. See `GRAPHICS-V2.md` for the root folder layout and recovery behavior. Covered court rendering and cosmetic menu previews redraw at 12 Hz while the HTML UI retains normal browser responsiveness.

Expand **Equipment colors** in each player panel to independently customize jersey, shorts, shoes, socks, headband, arm sleeves, wristbands, accessories and accents. Item palettes remain the defaults. Selected equipment persists in the existing `basketball2MatchV1` save; the Tour stores its player's equipment in its supported save. Small optional `profile.equipment` defaults use the same region schema. Menus, real GLBs and generated fallback players use one appearance resolver; skin stays separate, and live updates change only that player's materials. Blue and coral mark the teams. Local human players have bright cyan and gold rings with matching P1 and P2 labels. Region overrides support `color`, optional `accent`/`sole`, accessory `enabled`, and sleeve/wristband `side` (`left`, `right`, `both`). No duplicate large model assets are required.

Dunk rise is solved from the player's actual shoulder and extended arm reach. The finishing hand and ball reach just above the rim while the knees stay below it, across guard/wing/center rigs and generated players. Rim hangs use that same body height, and the scored-dunk landing continues during the inbound delay. Pausing suspends both the finish and inbound timers. The dedicated browser regression checks twelve rig/fallback/hang combinations, smooth per-frame motion, rim-height contact, one attempt/score and a completed landing.

A close, grounded defender facing the gather lane can spoil a smothered dunk from an average finisher, including under the rim. This body-wall check uses court-plane positioning; it does not award a block unless a real hand touches the ball. Strong, well-gathered posters remain possible, while hands-up coverage and a timed palm can still stop elite finishers. Off-lane trailers and mistimed airborne reaches do not receive the same planted-wall protection.

Shot timing, distance, momentum, stamina, shot type and pressure determine repeatable physical aim error. Good open jumper timing has a forgiving band; standing close shots select a layup, and tapped open layups receive finishing touch while still launching a real ball. The gather keeps the release clear of the rim underside. Pressure, body contact and timed blocks still matter. Glass dimensions and rim tube radius come from one render/collision contract; swept slab collisions reflect once, torus contacts use their 3D normal, and scoring requires a downward plane crossing with clearance for the whole ball. Bank shots physically rebound off the board. Steals have a readable windup, a live reach interval, and recovery after a miss. Score/out-of-bounds delays advance with simulation, so pausing and restarting cannot trigger stale inbound callbacks.

## Validation

All JavaScript files can be syntax-checked with `node --check`. The scripts are classic browser scripts and must remain in the order listed in `index.html` because they share the preserved game state while keeping each system in a separate file.

Run the dependency-free regression suite:

```sh
node --test game/basketball2/tests/*.test.cjs
```

Run the real browser integration smoke test with the repository's Playwright development dependency:

```sh
node game/basketball2/tests/browser-smoke.cjs
node game/basketball2/tests/menu-layout.cjs
node game/basketball2/tests/player-gameplay-browser.cjs
node game/basketball2/tests/ai-gameplay-browser.cjs
node game/basketball2/tests/ai-mismatch-browser.cjs
node game/basketball2/tests/ai-angle-drive-browser.cjs
node game/basketball2/tests/controller-browser.cjs
node game/basketball2/tests/controller-device-switch-browser.cjs
node game/basketball2/tests/rebound-movement-browser.cjs
node game/basketball2/tests/role-playstyle-browser.cjs
node game/basketball2/tests/side-midrange-browser.cjs
node game/basketball2/tests/side-layups-browser.cjs
node game/basketball2/tests/layup-defense-browser.cjs
node game/basketball2/tests/side-shot-input-browser.cjs
node game/basketball2/tests/shot-meter-browser.cjs
node game/basketball2/tests/custom-rosters-browser.cjs
node game/basketball2/tests/quickplay-ovr-browser.cjs
node game/basketball2/tests/rise-save-transfer-browser.cjs
node game/basketball2/tests/equipment-ui-browser.cjs
node game/basketball2/tests/equipment-browser.cjs
node game/basketball2/tests/ai-defense-browser.cjs
node game/basketball2/tests/flight-defense-browser.cjs
node game/basketball2/tests/screen-counters-browser.cjs
node game/basketball2/tests/footwork-browser.cjs
node game/basketball2/tests/three-reads-browser.cjs
node game/basketball2/tests/local-gamepads-browser.cjs
node game/basketball2/tests/offensive-autoplay-browser.cjs
node game/basketball2/tests/dunk-finish-browser.cjs
```

The browser tests serve source through request interception, without a development server. Set `BASKETBALL_CHROME` to use a system Chrome executable, `THREE_BUNDLE` to an existing Three.js 0.160 UMD bundle for offline testing, and `BASKETBALL_SCREENSHOTS` to an existing output directory to capture desktop/mobile views. Gameplay checks exercise all eight solo/local configurations, all nine offense selections, continuous AI possessions, passes/interceptions, switching, scoring, pause/rematch/menu, shared camera resizing, and Tour save/load. Menu checks cover four desktop/mobile sizes, artwork decoding, keyboard focus/activation, and style persistence through reloads and Tour. Player gameplay checks decode all three GLBs in Three.js, verify skeletal movement, make 54 open layups/jumpers using keyboard events across the three builds and both sides of the basket, and verify local and mobile rendering and repeated model disposal. Runtime unit tests use `THREE_BUNDLE` when supplied; asset and shooting pipeline tests do not require a renderer.

Automated keyboard, touch-pointer, and single/dual gamepad-frame checks complement browser simulation. Physical touchscreen/gamepad feel and frame pacing on low-end devices still require on-device playtesting. The tactical director is a bounded rule-based system using cached team decisions; it does not train a model or read hidden inputs.

AI browser checks run the actual bot, movement, passing, gather, GLB animation, collision and scoring systems. They verify close finishes across all three player builds, running drives from 5–6 meters, a specialist's open jumper and three, rejection of covered/out-of-range threes, completed rim feeds with nearly aligned teammates, a safe reset against packed paint, a real layup contest and more anticipatory expert defense. The court-read and coordination tests cover blocked paths, help defenders, predicted interceptors, guarded catches, stable perception error, single receiving reservations, spacing and recovery.

The mismatch browser check verifies immediate big-on-small finishes across twelve seeded possessions, caution against rim protection/help/timed blocks, sustained clear-lane running layups across four player builds, retention of a valuable open three, and a genuine gather collision that can still deflect a size-advantaged attempt.

The defensive benchmark defaults to **20 identical input sequences per scenario**: right, left, baseline and crossover drives on Impossible in both 2v2 and 3v3, plus Rookie/Hard right-drive controls (240 possessions). It runs actual human movement, supporting bots, collisions, stamina, gathers and scoring. Contest is measured at gather and actual release; contact instrumentation records defender overlap streaks and collision-caused open finishes. It also exercises a physical planted-screen switch/drop and a situational trap/rotation/recovery. Match tendency memory survives repeated possessions. `BASKETBALL_DRIVE_ATTEMPTS` can shorten a debugging run; acceptance uses the default 20.

The offensive autoplay suite runs active 2v2/3v3 interior and perimeter lineups for a minute each through the entire simulation. It checks completed passes, planted screens, moving cuts, distinct team actions, multiple actual shot attempts, bounded consecutive exchanges and absence of long same-team stalled possessions. Raw shot gaps, turnovers and possession durations are reported separately so an inbound delay or change of possession is not mistaken for one offense holding indefinitely. Reported milliseconds per simulation tick exclude rendering and are informational; they do not replace mobile hardware measurements. The equipment suites verify GLB and generated-fallback regions, skin isolation, live updates and texture disposal, saved colors, cooperative outfits, mobile layout, play calls and independent Tour/Quick Play profiles.

Controller tests cover one/two Xbox-style input streams, independent player maps, hotplug, saved and malformed configuration, axes/triggers/combos, safe rebinding and neutral release gates. The browser check supplies virtual Gamepad API hardware while running the actual UI, input manager, animation, movement, shooting, passing, skills, takeover and pause logic; it also checks capture/manual input, persistence, disconnects and desktop/mobile setup layouts. Physical controller pairing, device-specific drivers and hardware feel require a real connected controller.

Browser gameplay tests use the bundled GLBs as hosted-response fixtures by default. Set `BASKETBALL_LIVE_MODELS=1` to request the actual R2 files; the player gameplay test then requires all three remote assets to load without fallback, testing the public host's browser CORS behavior as well as gameplay.
