// Process references both ways: the Erlang root hands the JS side a worker,
// and the JS side hands the Erlang root a process of its own.

import { remoteClient, wsClientSpawner, defineActor } from "./posipaki.mjs";

const url = process.argv[2] ?? "ws://127.0.0.1:8097";
const sleep = (ms) => Bun.sleep(ms);

async function until(predicate, ms = 3000) {
  const deadline = Date.now() + ms;
  while (Date.now() < deadline) {
    if (predicate()) return true;
    await sleep(20);
  }
  return false;
}

const ok = (label, cond) => console.log(cond ? `ok   ${label}` : `FAIL ${label}`);

const live = remoteClient("live", wsClientSpawner(url));
const root = await live.spawn({});
await root.ready();

const messages = [];
root.subscribe("message", (message) => messages.push(message));

// ── Erlang → JS: the root hands over a worker ───────────────────────────────
root.send({ type: "WORKER" });
const hasWorker = await until(() => messages.some((m) => m.type === "WORKER"));
const handed = messages.find((m) => m.type === "WORKER")?.worker;
ok("the root handed out a process reference", hasWorker && typeof handed?.send === "function");
ok("the worker's id is the server's (even)", handed?.ref?.id === 2);
console.log("worker", handed?.pname, handed?.ref?.id);

const pongs = [];
// A reference that crossed is nobody's to hear until this side keeps it.
handed.holdRef();
handed.subscribe("message", (message) => pongs.push(message));
handed.send({ type: "PING" });
ok("the handed-out process answers", await until(() => pongs.some((m) => m.type === "PONG")));

const workerState = await handed.$reflection["inspect.getState"]();
ok("a worker answers inspect.getState", typeof workerState?.pings === "number");

const foundEcho = await root.$reflection["inspect.find"]("echo");
ok("inspect.find finds a served process", foundEcho?.ref?.pname === "echo");
const tree = await root.$reflection["inspect.getTree"]();
ok(
  "the root's tree lists the worker",
  Array.isArray(tree?.children) && tree.children.some((child) => child.pname === "echo"),
);
console.log("tree", JSON.stringify(tree));

// ── JS → Erlang: the root is handed a process of ours ───────────────────────
const helperDefinition = defineActor({
  name: "helper",
  setup: () => ({ hellos: 0, lates: 0, pongs: 0 }),
  handlers: {
    HELLO() {
      this.state.hellos += 1;
      this.emit({ type: "ACK" });
    },
    LATE() {
      this.state.lates += 1;
    },
    PONG() {
      this.state.pongs += 1;
    },
    REPORT(message) {
      this.state.report = message;
    },
  },
});
const helper = await helperDefinition.spawn(null);
await helper.ready();

root.send({ type: "HERE", helper });
const hasHelper = await until(() => messages.some((m) => m.type === "HAS_HELPER"));
const helperId = messages.find((m) => m.type === "HAS_HELPER")?.id;
ok("the Erlang side read our process reference", hasHelper);
ok("our process's id is ours (odd)", typeof helperId === "number" && helperId % 2 === 1);
console.log("helper id", helperId);

ok("the Erlang side sent to our process", await until(() => helper.state?.hellos === 1));

// The reference is usable from any Erlang process holding the connection pid,
// not only from the actor that received it.
root.send({ type: "TELL" });
ok("another Erlang process can use it", await until(() => helper.state?.lates === 1));

// ── one handle API for a local actor and a posipaki ref ─────────────────────
root.send({ type: "UNIFORM", helper });
const reported = await until(() => helper.state?.report !== undefined);
const report = helper.state?.report ?? {};
ok("a local Erlang actor: send, subscribe, state", reported && report.local === true);
ok("a posipaki ref: the same verbs", reported && report.far === true);
ok(
  "state answers for both",
  report.local_state?.[0] === "ok" && report.far_state?.[0] === "ok",
);
console.log(
  "uniform",
  JSON.stringify(report.local_state),
  JSON.stringify(report.far_state),
);

// ── a gen_server pid: detected through proc_lib, state through sys ──────────
root.send({ type: "GEN_SERVER" });
await until(() => messages.some((m) => m.type === "GEN_SERVER"));
const gs = messages.find((m) => m.type === "GEN_SERVER")?.pid;
ok("a gen_server pid arrives as a handle", typeof gs?.send === "function");
gs.holdRef();
gs.tune(["state", "exit"]);
ok("its state arrives on tune", await until(() => gs.state?.answer === 42));
const gsState = await gs.$reflection["inspect.getState"]();
ok("inspect.getState reads a gen_server", gsState?.answer === 42);
const gsTree = await root.$reflection["inspect.getTree"]();
ok(
  "the tree marks it running",
  Array.isArray(gsTree?.children) &&
    gsTree.children.some((child) => child.pname === "gs" && child.status === "running"),
);
console.log("gs state", JSON.stringify(gsState));
gs.stop();

// ── a supervisor pid: the one bare process with a child list ────────────────
root.send({ type: "SUPERVISOR" });
await until(() => messages.some((m) => m.type === "SUPERVISOR"));
const sup = messages.find((m) => m.type === "SUPERVISOR")?.pid;
ok("a supervisor pid arrives as a handle", typeof sup?.send === "function");
sup.holdRef();
const supTree = await root.$reflection["inspect.getTree"]();
const supNode = supTree?.children?.find((child) => child.pname === "sup");
ok("the supervisor is running", supNode?.status === "running");
const inner = supNode?.children?.find((child) => child.pname === "inner");
ok("its child supervisor is in the tree", inner?.status === "running");
ok(
  "the nested child is walked too",
  Array.isArray(inner?.children) && inner.children.some((child) => child.pname === "worker"),
);
const foundWorker = await root.$reflection["inspect.find"]("worker");
ok("inspect.find finds a supervisor's child", foundWorker?.ref?.pname === "worker");
console.log("sup", JSON.stringify(supNode));
sup.stop();

// ── an idiomatic Erlang term: a tuple with a string and self() ──────────────
root.send({ type: "TERM" });
await until(() => messages.some((m) => m.type === "TERM"));
const pair = messages.find((m) => m.type === "TERM")?.pair;
ok("a tuple arrives as an array", Array.isArray(pair) && pair[0] === "hi");
ok("self() arrives as the root handle", pair?.[1]?.ref?.id === 0);
console.log("term", JSON.stringify(pair?.[0]), pair?.[1]?.pname, pair?.[1]?.ref?.id);

// ── a bare Erlang pid: an address and nothing else ──────────────────────────
root.send({ type: "BARE" });
await until(() => messages.some((m) => m.type === "BARE"));
const bare = messages.find((m) => m.type === "BARE")?.pid;
ok("a bare pid arrives as a process handle", typeof bare?.send === "function");
bare.holdRef();
ok("it has no state", bare.state === null);

// The reply goes to a process reference the bare pid was given.  A message to
// the client's root would land in the proxy's own handlers, not in a
// subscriber, so the reference here is the helper.
bare.send({ type: "PING", reply: helper });
ok(
  "the bare pid answers the reference it was given",
  await until(() => helper.state?.pongs === 1),
);

const stopped = bare.stop().then(
  () => "ended",
  (error) => `rejected: ${error.message}`,
);
const outcome = await Promise.race([stopped, sleep(2000).then(() => "pending")]);
ok("stopping it ends the handle", outcome === "ended");
console.log("bare stop:", outcome);

// inspect.exit ends a served process.
const ending = handed.wait();
await handed.$reflection["inspect.exit"]();
ok("inspect.exit ends the process", await Promise.race([
  ending.then(() => true),
  sleep(2000).then(() => false),
]));

root.stop();
helper.send({ type: "STOP" });
await sleep(200);
process.exit(0);
