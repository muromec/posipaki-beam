# Protocol reference

The connection is one WebSocket carrying one JSON object per message, speaking
`json.v1`. Credit for the design belongs to posipaki; this file lists the subset
the Erlang side implements.

## Frames

| frame | direction | meaning |
| --- | --- | --- |
| `$proto` | both | the version, `json.v1`; the first frame each way |
| `$init` | client → Erlang | spawn arguments, and the client's name for its end |
| `$tune` | client → Erlang | which of `state`, `message`, `exit` should cross |
| `$msg` | both | a message to a process, or one it emits |
| `$stop` | client → Erlang | end a process; on the root, end the session |
| `$pause`, `$resume` | client → Erlang | stop or resume delivering messages |
| `$r.methods` | Erlang → client | what a process can answer; `[]` for now |
| `$state` | Erlang → client | a process's public state |
| `$exit` | Erlang → client | a process ended, with a code and its last state |
| `$error` | Erlang → client | the wire cannot be spoken over any more |

## Addresses and ids

A frame about a process carries its id as `to`. The two sides allocate from one
space split by parity:

- the server takes the even ids, the client the odd ones;
- each side's root is the first id of its own parity: 0 for the server, 1 for
  the client;
- an id is allocated when a process first crosses and is never reused;
- the same process handed over twice keeps one id.

## Reflection

| frame | direction | meaning |
| --- | --- | --- |
| `$r.methods` | Erlang → client | the names a process can answer, sent when it crosses |
| `$r.call.<name>` | both | `{seq, args}` addressed to a process |
| `$r.result.<name>` | both | `{seq, value}` or `{seq, error}`, with no address |

An answer names the seq it settles, not a process. The connection answers `inspect.getState`, `inspect.getTree`, `inspect.find` and
`inspect.exit` for every process it serves, beside whatever the actor's own
`methods/0` announces.

## Process references

Inside a value, a process is `{"$p":{"id":Id,"pname":Name}}`. Decoding replaces
it with a handle: `{far, Id, Pname}` in Erlang, `RemoteProcess` in JS. A bare
Erlang pid and an actor module both cross this way; the difference is only what
the Erlang side serves (state and messages, or just an address).

## Durable protocol

`posipaki_journal_actor` serves a `posipaki_journal_srv` and speaks:

| message | direction | meaning |
| --- | --- | --- |
| `ATTACH` | JS → Erlang | send the records the log already holds |
| `DETACH` | JS → Erlang | nobody is watching any more |
| `ADD_RECORD` | JS → Erlang | `{requestId, request}`: write one request |
| `RECORD` | Erlang → JS | one record, in log order |
| `RECORD_ACCEPTED` | Erlang → JS | the request was written |
| `RECORD_REJECTED` | Erlang → JS | the spec refused it, with a reason |

The record goes out before the answer, so a follower has folded it by the time
its caller hears that the request was taken.

## Left out

No byte streams or blobs, no fragmentation, no compression, no TLS. A frame is
capped at 1 MiB and the `$proto`/`$init` handshake at 15 seconds; admission is a
listener hook, and `$release` forgets an id without stopping its process.
