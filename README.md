# posipaki-beam

Prototypes of Erlang/Elixir services that speak posipaki's own remote protocol.
The library already has a client for Erlang's distribution protocol
(`posipaki-erlang-bridge`); this is the other direction: a BEAM node that a JS
posipaki client connects to as if the served actor were any other remote actor.

## Prototype 1: a live counter over ws/json.v1

`src/posipaki_ws.erl` is a WebSocket server with no dependencies: HTTP upgrade,
RFC 6455 framing, and the server half of posipaki's `json.v1` seam. It serves one
actor per connection at id 0. `src/demo_counter.erl` is the actor: it answers
`PING` and `ADD`, and pushes a `TICK` every two seconds.

The client is unmodified posipaki:

```js
const live = remoteClient("live", wsClientSpawner("ws://127.0.0.1:8099"));
const proc = await live.spawn({ start: 5 });
proc.send({ type: "ADD", n: 3 });
```

### What it answers

| frame | direction | meaning |
| --- | --- | --- |
| `$proto` | both | `json.v1` |
| `$init` | client → Erlang | args, and the name the client calls this end |
| `$tune` | client → Erlang | which of `state`, `message`, `exit` cross |
| `$msg` | both | a message to the served actor, or one it emits |
| `$stop` | client → Erlang | end the session |
| `$r.methods` | Erlang → client | `[]`; there is no reflection surface yet |
| `$state` | Erlang → client | the actor's public state |
| `$exit` | Erlang → client | the session ended |

### Run it

```sh
erlc -o src src/*.erl
erl -noshell -pa src -eval 'posipaki_ws:start(), receive stop -> ok end.'
# in another terminal
bun test/client.mjs
```

The four checks pass: state on tune, PING/PONG, ADD moving the state, and a TICK
the client never asked for.

### Left out on purpose

No byte streams, no process references beyond the root, no reflection calls, no
fragmentation, no compression, no TLS, no cookie or admission check. `$pause`
drops messages; `$resume` restores them. The point is the seam, not a complete
implementation of it.

## Prototype 2: the durable authority on the BEAM

`src/demo_journal.erl` is a durable-actor authority whose log, filter and fold
live in Erlang. A JS `makeDurableProxyActor` is the follower; it holds no
authority, sends `ADD_RECORD`, and folds the records the journal emits.

The journal is one registered Erlang process shared by every connection. A
connection only holds its pid, so a second follower that attaches later reads
the history from the BEAM — the same split `makeDurableActor` draws between the
authority and the connection that serves it.

`test/durable.mjs` builds the follower's log channel over the remote actor's
messages, then checks:

- a request is written and folded (count 5);
- a negative number is refused by the Erlang filter, with its reason;
- a request that would pass 100 is refused as full;
- a second connection's follower gets the history from Erlang.

### Run both

```sh
erlc -o src src/*.erl
erl -noshell -pa src -eval \
  'posipaki_ws:start(#{port => 8099, actor => demo_counter}),
   posipaki_ws:start(#{port => 8098, actor => demo_journal}),
   receive stop -> ok end.'
bun test/client.mjs    # prototype 1
bun test/durable.mjs   # prototype 2
```

## What this suggests for a library

The wire half (`posipaki_ws`) is generic: an Erlang behaviour with
`init/1`, `handle/2`, `public/1` would make it reusable, and an Elixir wrapper
around that behaviour would be thin. The durable half is a second behaviour:
an authority process that owns a record log and answers `ADD_RECORD`. Both are
independent of the demo actors, which are the only things written for this
prototype.

The seam is small — six frames in, four out — and the JS side needed no
changes at all. That is the part worth keeping.
