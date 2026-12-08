# posipaki-beam

Erlang services that speak posipaki's own remote protocol. The library already
has a client for Erlang's distribution protocol (`posipaki-erlang-bridge`); this
is the other direction: a BEAM node that a JS posipaki client connects to as if
the served actor were any other remote actor. No changes were needed on the JS
side.

## Layout

| file | what it is |
| --- | --- |
| `src/posipaki_actor.erl` | the behaviour a served actor implements: `init/1`, `handle/2`, `public/1`, optional `tick/1` |
| `src/posipaki_ws.erl` | a listener: one port, one actor module, one connection process per client |
| `src/posipaki_ws_conn.erl` | one connection: HTTP upgrade, RFC 6455 framing, and the server half of `ws/json.v1` |
| `src/posipaki_journal.erl` | the behaviour a durable authority implements: `filter/2`, `map/2`, `reduce/2`, `public/1` |
| `src/posipaki_journal_srv.erl` | a durable authority process: the log, the fold, the four rules |
| `src/posipaki_journal_actor.erl` | the durable protocol (`ADD_RECORD`, `ATTACH`, `DETACH`) as a served actor |
| `src/posipaki_ws_app.erl`, `_sup.erl` | the OTP application and supervisor |
| `src/demo_counter.erl` | a live counter: answers PING/ADD, pushes TICK |
| `src/demo_echo.erl` | a worker the root hands to the far side |
| `src/demo_journal.erl` | the durable spec: add a positive number, never pass 100 |

## The wire

| frame | direction | meaning |
| --- | --- | --- |
| `$proto` | both | `json.v1` |
| `$init` | client → Erlang | args, and the name the client calls this end |
| `$tune` | client → Erlang | which of `state`, `message`, `exit` cross |
| `$msg` | both | a message to a served process, or one it emits |
| `$stop` | client → Erlang | end a served process; on the root, end the session |
| `$pause`, `$resume` | client → Erlang | stop or resume delivering messages |
| `$r.methods` | Erlang → client | `[]`; there is no reflection surface yet |
| `$state` | Erlang → client | a process's public state |
| `$exit` | Erlang → client | a process ended |

A process reference crosses as `{"$p":{"id":Id,"pname":Name}}`. The two sides
number from one space split by parity — the server takes the even ids, the
client the odd ones — so an id names one process on the connection, and the
parity says which side holds it. The root is id 0.

An Erlang pid is a handle, like a posipaki process handle, and the prototype
serves both kinds:

- `{hand_out, Name}` hands out a **worker** an actor module the connection
  serves: it has state, emits messages, and answers when it is tuned.
- `{hand_out_pid, Pid}` hands out a **bare pid**: an address and nothing else.
  Inbound `$msg` arrives as `{posipaki, Connection, FromName, Body}`, and the
  process answers with `posipaki_ref:send(Connection, Ref, Body)` using a
  reference the body carried. A monitor sends `$exit` when the pid dies. A bare
  handle never sends `$state` and never announces methods, which is exactly how
  the JS side tells it from a worker.

Both directions are exercised:

- the root hands the client a worker at id 2; the client holds the reference,
  sends it `PING`, and hears `PONG` addressed to id 2;
- the client hands the root a process of its own at an odd id; the root answers
  the reference's id with `HELLO`, and that process receives it.

A reference the client receives must be `holdRef()`-ed before subscribing: the
client drops what nobody keeps.

## Run

Everything: unit tests, then the four wire tests.

```sh
./test/run.sh
```

By hand:

```sh
./start.sh            # builds ebin/, starts both services
bun test/client.mjs    # live counter
bun test/refs.mjs      # process references both ways
bun test/durable.mjs   # the Erlang durable authority, followed from JS
bun test/conformance.mjs  # Erlang verdicts and folds vs the JS spec
```

`test/conformance.mjs` needs a fresh journal; `test/run.sh` gives each group its
own VM.

## The OTP application

```erlang
application:set_env(posipaki_ws, journal,
                    #{name => posipaki_journal, spec => demo_journal}),
application:set_env(posipaki_ws, listeners,
                    [#{name => live, port => 8099, actor => demo_counter,
                       workers => [{<<"echo">>, demo_echo}]}]),
application:ensure_all_started(posipaki_ws).
```

A listener started by hand is the same thing:
`posipaki_ws:start_link(#{name => live, port => 8099, actor => demo_counter,
workers => [{<<"echo">>, demo_echo}]})`.

## Left out on purpose

No byte streams or blobs, no reflection calls, no fragmentation, no
compression, no TLS, no admission check. A worker is spawned per connection, not
shared. `$release` is not implemented. The point is the seam and the two
authorities, not a complete implementation of the protocol.
