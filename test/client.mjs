// Probe the Erlang side with posipaki's own client: spawn, read state,
// send a message, hear a push, then stop.

import { remoteClient, wsClientSpawner } from "/home/muromec/src/posipaki/dist/remote/index.js";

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
await Bun.sleep(150);
proc.send({ type: "PING" });
await Bun.sleep(150);
proc.send({ type: "ADD", n: 3 });

// A push the client never asked for, beyond the first tune.
const deadline = Date.now() + 4000;
while (!said.some((m) => m.type === "TICK") && Date.now() < deadline) {
  await Bun.sleep(50);
}

const ok = (label, cond) =>
  console.log(cond ? `ok   ${label}` : `FAIL ${label}`);
ok("state arrives on tune (count 5)", states.some((s) => s?.count === 5));
ok("PING is answered", said.some((m) => m.type === "PONG" && m.count === 5));
ok("ADD moves the state", states.some((s) => s?.count === 8));
ok("the Erlang side pushes TICK", said.some((m) => m.type === "TICK"));

proc.stop();
await Bun.sleep(200);
process.exit(said.some((m) => m.type === "TICK") ? 0 : 1);
