// Where the posipaki build lives.  Override with POSIPAKI_ROOT when the
// checkout is somewhere else.

const root = process.env.POSIPAKI_ROOT ?? "/home/muromec/src/posipaki";

const remote = await import(`${root}/dist/remote/index.js`);
const core = await import(`${root}/dist/index.js`);
const durable = await import(`${root}/packages/durable-actor/dist/index.js`);

export const { remoteClient, wsClientSpawner } = remote;
export const { defineActor } = core;
export const { makeDurableActor, makeDurableProxyActor, logChannel, requesting } = durable;
