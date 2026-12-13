// Evaluate the expansion only after the base engine owns a world. Some of
// its installers attach to that instance, others extend the prototype.
import "./hearthmouse-expansion.mjs";
import "./hearthmouse-kingdom-controls.mjs";
import { installBurrow } from "./hearthmouse-kingdom.mjs";
import { installKingdomMenu } from "./hearthmouse-kingdom-menu.mjs";
import { registerFrameVisualStage } from "./hearthmouse-performance-manager.mjs";
import { prepareProceduralRig } from "./hearthmouse-procedural-characters.mjs";

export function houseReady(engine) {
  return !!(engine?.__expansion && engine.__livingHouse && engine.__survivalUpgradeInstalled &&
    engine.__giantCampaignInstalled && engine.__giantPredatorsInstalled && engine.__regionalHuntersInstalled &&
    engine.__nightCatPressureGuardInstalled && engine.prepareGiantHouse);
}

export function prepareTitle(engine) {
  if (!houseReady(engine) || engine.snapshot.phase !== "intro") {
    throw new Error("Hearthmouse started before the house was ready.");
  }
  // The intro uses a real camera in the nest. Give it the same materials,
  // deck, furniture and characters as night one, without starting a night.
  engine.prepareGiantHouse();
  // The two intro actors are replaced by the real spawns in beginNight.
  // Frame the carpet and bookcase outside the nest, leaving the menu clear.
  const cat = engine.cats[0].rig.root, mouse = engine.mice[0].rig.root;
  cat.position.set(-4.96, 0, .12);
  cat.rotation.y = Math.PI + .12;
  mouse.position.set(-5.02, .025, 1.15);
  mouse.rotation.y = Math.PI + .72;
  for (const actors of [engine.cats, engine.mice]) {
    for (const actor of actors) prepareProceduralRig(actor);
  }
  if (!engine.__giantHouse || !engine.world.__houseFinished ||
      !engine.world.root.getObjectByName("heirloom-furniture-living")) {
    throw new Error("Hearthmouse could not prepare the updated interiors.");
  }
  installBurrow(engine, window.HearthmouseInternals);
  installKingdomMenu(engine);
}

const opening = new WeakSet();
registerFrameVisualStage("title-camera", engine => {
  if (engine.snapshot.phase !== "intro") {
    if (opening.delete(engine)) engine.playerView.visible = true;
    return;
  }
  opening.add(engine);
  engine.playerView.visible = false;
  const camera = engine.camera;
  // On a portrait phone the controls are below the actors, not alongside.
  const portrait = camera.aspect < 1;
  camera.position.set(-5.04, portrait ? .10 : .129, portrait ? 1.78 : 1.53);
  camera.rotation.set(portrait ? -.176 : .119,
    portrait ? -.045 : Math.atan(Math.min(.68, .303 * camera.aspect)), 0, "YXZ");
});
