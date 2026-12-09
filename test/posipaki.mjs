// The client side of the wire: the published packages, pinned in package.json.
// No posipaki checkout is needed.

export { remoteClient, wsClientSpawner } from "posipaki/remote";
export { defineActor } from "posipaki";
export {
  makeDurableActor,
  makeDurableProxyActor,
  logChannel,
  requesting,
} from "posipaki-durable-actor";
