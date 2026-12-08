// The second direction: an Erlang journal is the durable authority, and JS
// posipaki followers only fold what it emits.

import { remoteClient, wsClientSpawner } from "/home/muromec/src/posipaki/dist/remote/index.js";
import {
  makeDurableProxyActor,
  requesting,
} from "/home/muromec/src/posipaki/packages/durable-actor/dist/index.js";

const url = process.argv[2] ?? "ws://127.0.0.1:8098";

// The same rules the Erlang journal applies, so its records fold here.
const spec = {
  filter: (state, request) =>
    request.n > 0 && (state?.count ?? 0) + request.n <= 100
      ? { pass: true }
      : { refuse: request.n > 0 ? "the journal is full" : "n must be positive" },
  map: (_state, request) => ({ id: `local-${request.n}`, n: request.n }),
  reduce: (state, record) => ({ count: (state?.count ?? 0) + record.n }),
  diff: (before, after) => [
    { n: after.count - (before?.count ?? 0) },
  ],
};

// A read-only log over the records the authority emits.
function logFromProcess(proc) {
  const readers = new Set();
  const held = [];
  let handed = false;
  proc.subscribe("message", (message) => {
    if (message?.type !== "RECORD") return;
    if (readers.size === 0) return void held.push(message.record);
    for (const reader of [...readers]) reader(message.record);
  });
  return {
    send: async () => {},
    onFrame(handler) {
      readers.add(handler);
      if (!handed) {
        handed = true;
        for (const record of held.splice(0)) handler(record);
      }
      return () => readers.delete(handler);
    },
    onClose: () => () => {},
    onError: () => () => {},
    close: async () => {},
    info: { records: held.length },
    control: () => {},
    hasFrames: async () => false,
  };
}

const ok = (label, cond) => console.log(cond ? `ok   ${label}` : `FAIL ${label}`);
const sleep = (ms) => Bun.sleep(ms);

async function connect(name) {
  const def = remoteClient(name, wsClientSpawner(url));
  const proc = await def.spawn({});
  await proc.ready();
  return proc;
}

async function followerFor(proc) {
  const follower = makeDurableProxyActor(spec, { mode: "deferred" });
  const instance = await follower.spawn({ upstream: requesting(proc), log: logFromProcess(proc) });
  await instance.ready();
  return instance;
}

async function until(predicate, ms = 3000) {
  const deadline = Date.now() + ms;
  while (Date.now() < deadline) {
    if (predicate()) return true;
    await sleep(25);
  }
  return false;
}

const journal = await connect("journal");
const one = await followerFor(journal);

one.send({ type: "ADD_RECORD", requestId: "r1", request: { type: "ADD", n: 5 } });
ok("a record is written and folded", await until(() => one.state?.state?.count === 5));

const answers = [];
one.subscribe("message", (m) => answers.push(m));
one.send({ type: "ADD_RECORD", requestId: "r2", request: { type: "ADD", n: -2 } });
ok(
  "the Erlang filter refuses a negative",
  await until(() => answers.some((m) => m.type === "RECORD_REJECTED" && m.reason === "n must be positive")),
);

one.send({ type: "ADD_RECORD", requestId: "r3", request: { type: "ADD", n: 98 } });
ok(
  "the Erlang filter refuses a full journal",
  await until(() => answers.some((m) => m.type === "RECORD_REJECTED" && m.reason === "the journal is full")),
);

// A second connection and a second follower: the history comes from Erlang.
const journal2 = await connect("journal-two");
const two = await followerFor(journal2);
ok("a late follower gets the history", await until(() => two.state?.state?.count === 5));

one.stop();
two.stop();
journal.stop();
journal2.stop();
await sleep(200);
process.exit(0);
