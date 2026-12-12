import test from "node:test";
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { existsSync, readdirSync, readFileSync } from "node:fs";
import { houseReady, prepareTitle, release } from "./hearthmouse-client.mjs";

const dir = new URL(".", import.meta.url);
const read = name => readFileSync(new URL(name, dir), "utf8");

test("the web client matches the art, gameplay, page, styles and lobby release", () => {
  const html = read("index.html");
  const template = html.replace(/(\.\/hearthmouse-[\w-]+\.(?:mjs|css)\?v=)\w+/g, "$1BUILD");
  const digest = createHash("sha256").update(template);
  for (const name of readdirSync(dir).sort()) {
    if (name === "hearthmouse-client.mjs" || /(?:\.test|\.bench|-runtime-fixture)\.mjs$/.test(name)) continue;
    if (name === "build-browser.py" || /\.(css|mjs)$/.test(name)) digest.update(name + "\0" + read(name));
  }
  assert.equal(release, digest.digest("hex").slice(0, 12), "Rebuild with python game/hearthmouse/build-browser.py");
  for (const name of ["hearthmouse-client.mjs","hearthmouse-expansion.css","hearthmouse-giant-campaign.css"]) {
    assert.ok(html.includes("./" + name + "?v=" + release), name);
  }
  assert.ok(!html.includes('src="./hearthmouse-expansion.mjs"'));
  const lobby = new URL("../../lobby/lobby-core.html", dir);
  if (existsSync(lobby)) {
    const page = readFileSync(lobby, "utf8");
    assert.ok(page.includes("/game/hearthmouse/?v=" + release));
    assert.ok(page.includes('downloadRoute:"/game/hearthmouse/Hearthmouse-Browser.zip"'));
  }
});

test("an incomplete expansion cannot present the original room as the upgraded title", () => {
  const engine = {
    snapshot:{phase:"intro"}, __expansion:{}, __livingHouse:{}, __survivalUpgradeInstalled:true,
    __giantCampaignInstalled:true, __giantPredatorsInstalled:true, __regionalHuntersInstalled:true,
    __nightCatPressureGuardInstalled:true, prepareGiantHouse() {},
  };
  assert.ok(houseReady(engine));
  for (const field of Object.keys(engine).filter(k => k !== "snapshot")) {
    const incomplete = {...engine, [field]: null};
    assert.equal(houseReady(incomplete), false);
    assert.throws(() => prepareTitle(incomplete), /before the house was ready/);
  }
  assert.throws(() => prepareTitle({...engine, snapshot:{phase:"foraging"}}), /before the house was ready/);
});
