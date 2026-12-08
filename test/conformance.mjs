// The two implementations of the same spec must agree: the same requests get
// the same verdicts, and the two folds end at the same state.

import { remoteClient, wsClientSpawner } from "/home/muromec/src/posipaki/dist/remote/index.js";
import {
  makeDurableActor,
  makeDurableProxyActor,
  logChannel,
  requesting,
} from "/home/muromec/src/posipaki/packages/durable-actor/dist/index.js";

const url = process.argv[2] ?? "ws://127.0.0.1:8098";

const spec = {
  filter: (state, request) =>
    request.n > 0 && (state?.count ?? 0) + request.n <= 100
      ? { pass: true }
      : { refuse: request.n > 0 ? "the journal is full" : "n must be positive" },
  map: (_state, request) => ({ n: request.n }),
  reduce: (state, record) => ({ count: (state?.count ?? 0) + record.n }),
  diff: (before, after) => [{ n: after.count - (before?.count ?? 0) }],
};

function logFromProcess(proc) {
  const readers = new Set();
  let handed = false;
  proc.subscribe("message", (message) => {
    if (message?.type !== "RECORD") return;
    for (const reader of [...readers]) reader(message.record);
  });
  return {
    send: async () => {},
    onFrame(handler) {
      readers.add(handler);
      if (!handed) handed = true;
      return () => readers.delete(handler);
    },
    onClose: () => () => {},
    onError: () => () => {},
    close: async () => {},
    info: {},
    control: () => {},
    hasFrames: async () => false,
  };
}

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

// The JS authority: its log is local, but its spec is the same one.
const local = makeDurableActor(spec);
const localProc = await local.spawn({ log: logChannel([]) });
await localProc.ready();
// The authority goes down when nobody watches; this test is its watcher.
localProc.send({ type: "ATTACH" });
const localAnswers = [];
localProc.subscribe("message", (message) => localAnswers.push(message));

// The Erlang authority, followed over the wire.
const journal = await remoteClient("journal", wsClientSpawner(url)).spawn({});
await journal.ready();
const follower = makeDurableProxyActor(spec, { mode: "deferred" });
const followed = await follower.spawn({
  upstream: requesting(journal),
  log: logFromProcess(journal),
});
await followed.ready();
const erlangAnswers = [];
followed.subscribe("message", (message) => erlangAnswers.push(message));

const requests = [5, -2, 40, 0, 60, 15];
let agreed = true;

for (let index = 0; index < requests.length; index += 1) {
  const requestId = `c${index}`;
  const request = { type: "ADD", n: requests[index] };
  localProc.send({ type: "ADD_RECORD", requestId, request });
  followed.send({ type: "ADD_RECORD", requestId, request });

  const both = await until(
    () =>
      localAnswers.some((m) => m.requestId === requestId) &&
      erlangAnswers.some((m) => m.requestId === requestId),
  );
  if (!both) {
    agreed = false;
    console.log(`FAIL no answer for ${requestId}`);
    continue;
  }
  const mine = localAnswers.find((m) => m.requestId === requestId);
  const theirs = erlangAnswers.find((m) => m.requestId === requestId);
  const same =
    mine.type === theirs.type &&
    mine.reason === theirs.reason &&
    followed.state?.state?.count === localProc.state?.state?.count;
  if (!same) {
    agreed = false;
    console.log("FAIL", requestId, JSON.stringify(mine), JSON.stringify(theirs));
  }
}

ok("every verdict agrees", agreed);
ok(
  "the folds agree",
  await until(() => followed.state?.state?.count === localProc.state?.state?.count),
);
console.log(
  "fold",
  JSON.stringify(localProc.state?.state),
  JSON.stringify(followed.state?.state),
);

followed.stop();
localProc.send({ type: "STOP" });
journal.stop();
await sleep(200);
process.exit(agreed ? 0 : 1);
