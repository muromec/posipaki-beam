# posipaki-beam

Serve Erlang processes to posipaki clients, and keep a posipaki durable actor's
authority in Erlang.

It is the other end of the wire posipaki's `remoteClient` already speaks
(`ws/json.v1`). Your JS code does not change: an Erlang actor is a remote actor
like any other.

Two things you can build with it:

- an actor in Erlang, spawned and driven from JS over a WebSocket;
- a durable actor whose log and fold live in Erlang, followed from JS with
  `makeDurableProxyActor`.

Status: prototype. The protocol subset is listed in
[docs/protocol.md](docs/protocol.md).

## Quick start

Requires Erlang/OTP 27 or newer (for the built-in `json` module) and Node 22 or
newer for the client examples.

```sh
./start.sh
```

It starts the live demo on `ws://127.0.0.1:8099` and the journal demo on
`ws://127.0.0.1:8098`. In another terminal:

```js
import { remoteClient, wsClientSpawner } from "posipaki/remote";

const live = remoteClient("live", wsClientSpawner("ws://127.0.0.1:8099"));
const proc = await live.spawn({ start: 5 });
await proc.ready();

proc.subscribe("state", () => console.log("state", proc.state));
proc.subscribe("message", (m) => console.log("message", m));

proc.send({ type: "PING" });   // message { type: "PONG", count: 5 }
```

The actor also pushes a `TICK` every two seconds, which is the live half: the
server speaks without being asked.

## Writing an actor

An actor is a module shaped like a `gen_server`: `init/1` returns `{ok, State}`,
`handle_cast/2` is a message from the client, `public/1` is what the client sees
as state, and `tick/1` is optional.

```erlang
-module(my_actor).
-behaviour(posipaki_actor).
-export([init/1, handle_cast/2, public/1]).

init(Args) ->
    {ok, #{count => maps:get(<<"start">>, Args, 0)}}.

public(State) ->
    #{<<"count">> => maps:get(count, State)}.

handle_cast(#{<<"type">> := <<"PING">>}, State) ->
    {noreply, State, [
        #{<<"type">> => <<"PONG">>, <<"count">> => maps:get(count, State)}
    ]};
handle_cast(#{<<"type">> := <<"ADD">>, <<"n">> := N}, State) when is_integer(N) ->
    {noreply, State#{count => maps:get(count, State) + N}}.
```

Start a listener by hand:

```erlang
{ok, _} = posipaki_ws:start_link(#{name => live, port => 8099, actor => my_actor}).
```

Listener options: `port`, `ip` (default `any`, a dual-stack socket that takes
IPv4 and IPv6; pass `{127,0,0,1}` or `{0,0,0,0,0,0,0,1}` to stay on loopback),
`actor`, `workers`
(`[{Name, Module}]`), and `admit` — `fun(Headers) -> ok | {deny, Reason}` or
`{Module, Function}`, called with the lowercased upgrade headers before the
WebSocket is accepted. A refused upgrade gets `403`.

or through the application:

```erlang
application:set_env(posipaki_ws, listeners,
                    [#{name => live, port => 8099, actor => my_actor}]),
application:ensure_all_started(posipaki_ws).
```

Every served process also answers the introspection methods — `inspect.getState`,
`inspect.getTree`, `inspect.find` and `inspect.exit`; the connection provides
them itself. `init/1` is handed the arguments the
client spawned with. `handle_cast/2` is
handed one message and answers `{noreply, State}` or `{noreply, State, Emitted}`.
It is a pattern match on the message, one clause per message type; the demo
counter in `src/demo_counter.erl` is the small version of that idiom.
`public/1` is what the client sees as `state` after it tunes in. `tick/1`, if
exported, runs every two seconds and may emit on its own.

## Plain Erlang processes

A pid needs no behaviour. Put it in a value and it crosses as a process handle:

```erlang
{State, [#{<<"type">> => <<"pid">>, <<"pid">> => self()}]}
```

The client gets a process with `send`, `stop` and `wait`. A plain pid has no
state. A pid started through `proc_lib` — a gen_server, a supervisor, a
gen_statem — carries `'$initial_call'` in its process dictionary, which is how
OTP's own tools tell them apart; the adapter uses the same mark and asks `sys`
for the state. So a gen_server's state is readable through `inspect.getState`
and arrives on tune, and its node in the tree is `"running"`.

The adapter for a pid is `posipaki_bare`: it maps each posipaki concept to the
level the process offers. A gen_server/gen_statem gets a cast for a message,
`sys:get_state` for its state, `sys:suspend`/`resume` for pause, and
`gen_server:stop` for stop. A plain pid gets the `{posipaki, Connection, From,
Body}` envelope, no state and `exit/2`. A supervisor additionally answers
`which_children`, which is what its `getTree` node shows; a child that is itself
a supervisor is walked too, up to five levels.  `inspect.find` searches the
served names and those child ids, and `inspect.exit` ends the process it is
called on.

A message from that client arrives at the pid as

```erlang
{posipaki, Connection, FromName, Body}
```

and the process answers with `posipaki_ref:send(Connection, Ref, Body)`, where
`Ref` is a process reference the body carried.

Erlang terms are translated, not marked up: tuples become arrays, printable
charlists become strings, and pids become handles. So `{"hi", self()}` arrives
at posipaki as `["hi", <root handle>]`.

## A durable actor with its authority in Erlang

`demo_journal` is a spec — `filter/2`, `map/2`, `reduce/2`, `public/1` — and
`posipaki_journal_srv` runs it as a shared log process. `posipaki_ws` serves
`posipaki_journal_actor` for that process, which speaks the durable protocol.

Starting it:

```erlang
{ok, _} = posipaki_journal_srv:start_link(demo_journal, #{name => posipaki_journal}),
{ok, _} = posipaki_ws:start_link(#{name => journal, port => 8098,
                                   actor => posipaki_journal_actor}).
```

Following it from JS:

```js
const journal = await remoteClient("journal", wsClientSpawner("ws://127.0.0.1:8098")).spawn({});
await journal.ready();

const follower = makeDurableProxyActor(spec, {
  upstream: requesting(journal),
  log: logFromProcess(journal),   // a read-only channel over the records it emits
});
```

The full example — including the log channel and the spec — is
[`test/durable.mjs`](test/durable.mjs). `test/conformance.mjs` runs the same
requests against the Erlang authority and a JS one and compares every verdict
and the final fold.

## The same verbs for both kinds of process

`posipaki_handle` gives an Erlang process one API for a local actor and for a
reference to a posipaki process:

```erlang
Local = posipaki_handle:local(Connection, <<"echo">>),  % an actor we serve
Far   = posipaki_handle:far(Connection, Ref),            % a posipaki process we were handed
ok = posipaki_handle:subscribe(Local, self()),
ok = posipaki_handle:send(Far, #{<<"type">> => <<"HELLO">>}),
{ok, State} = posipaki_handle:state(Local).
```

Subscribers receive one event shape:

```erlang
{posipaki_event, {local, Id} | {far, Id}, {message, Body} | {state, State} | {exit, Code}}
```

`state/1` is immediate for a local actor. For a posipaki process the connection
asks the far side for a snapshot and waits for it.

## Tests

```sh
npm install    # the client side of the wire: posipaki and durable-actor
./test/run.sh
```

`run.sh` uses `node`; on a machine without npm it falls back to bun for the
install. It runs the eunit laws, then four wire tests: the live actor, process references
both ways, the durable follower, and the cross-language conformance check. Each
group gets its own Erlang VM and the script stops them on the way out.

The JS tests use the posipaki packages pinned in `package.json`; nothing else
on the machine is required.

## Packaging

Two packages, each with its own `rebar.config` and `.app.src`:

- `posipaki_ws` — the wire, the behaviour, the pid adapter, handles and
  introspection.
- `posipaki_journal` — the durable authority, depending on `posipaki_ws`.
- `posipaki_ws_cowboy` — the cowboy adapter, depending on `posipaki_ws`.

The root `build.sh` compiles both into one `ebin/` for the dev tests; each
package also builds alone with `rebar3 compile` / `rebar3 eunit` (the journal
app needs `posipaki_ws` in `_checkouts/` while it is unpublished). CI runs the
wire tests on Node 22 and OTP 27. MIT licensed (see `LICENSE`).

### Releasing

`rebar3 hex publish --dry-run --yes` passes for both packages. Publish
`posipaki_ws` first, then `posipaki_journal`, which depends on it; both need a
Hex key (`HEX_API_KEY` or `rebar3 hex user auth`). Tag `v0.1.0` once both are
on Hex.

## What it does not do

No streaming or blob values, no calls into a client process, no TLS (terminate
it in front of the listener), no fragmentation or compression. A frame is capped
at 1 MiB and the protocol/init handshake at 15 seconds; a connection outlives the
processes it serves (it traps exits). A worker is spawned per connection, not
shared. The protocol reference, including the id parity rule, is in
[docs/protocol.md](docs/protocol.md).
