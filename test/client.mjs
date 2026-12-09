// Probe the Erlang side with posipaki's own client: spawn, read state,
// send a message, hear a push, then stop.

import { remoteClient, wsClientSpawner } from "./posipaki.mjs";
import { sleep } from "./util.mjs";

const url = process.argv[2] ?? "ws://127.0.0.1:8099";
const live = remoteClient("live", wsClientSpawner(url));
const proc = await live.spawn({ start: 5, label: "beam" });

const said = [];
const states = [];
proc.subscribe("message", (msg) => {
  said.push(msg);
  console.log("message", JSON.stringify(msg));
});
proc.subscribe("state", () => {
  states.push({ ...proc.state });
  console.log("state  ", JSON.stringify(proc.state));
});

await proc.ready();
await sleep(150);
proc.send({ type: "PING" });
await sleep(150);
proc.send({ type: "ADD", n: 3 });

// A method the Erlang actor announced: the client calls it like any other
// reflection method.  Wait for the ADD to be folded first, so the answer is
// the state the test expects.
const deadlineMethods = Date.now() + 2000;
while (typeof proc.$reflection?.get !== "function" && Date.now() < deadlineMethods) {
  await sleep(20);
}
while (!states.some((s) => s?.count === 8) && Date.now() < deadlineMethods) {
  await sleep(20);
}
const got = await proc.$reflection.get();
const stateByMethod = await proc.$reflection["inspect.getState"]();
const tree = await proc.$reflection["inspect.getTree"]();

// A push the client never asked for, beyond the first tune.
const deadline = Date.now() + 4000;
while (!said.some((m) => m.type === "TICK") && Date.now() < deadline) {
  await sleep(50);
}

const ok = (label, cond) =>
  console.log(cond ? `ok   ${label}` : `FAIL ${label}`);
ok("state arrives on tune (count 5)", states.some((s) => s?.count === 5));
ok("PING is answered", said.some((m) => m.type === "PONG" && m.count === 5));
ok("ADD moves the state", states.some((s) => s?.count === 8));
ok("a reflection method answers", got?.count === 8);
ok("inspect.getState answers", stateByMethod?.count === 8);
ok("inspect.getTree answers", tree?.pname === "live" && Array.isArray(tree?.children));
ok("the Erlang side pushes TICK", said.some((m) => m.type === "TICK"));

proc.stop();
await sleep(200);
process.exit(said.some((m) => m.type === "TICK") ? 0 : 1);
