# posipaki_ws_cowboy

A [cowboy](https://hex.pm/packages/cowboy) WebSocket route that speaks posipaki's
wire through the transport-agnostic session in `posipaki_ws`.  Use it when the
HTTP server is already cowboy; the private RFC 6455 framing in `posipaki_ws` is
not used.

```erlang
Dispatch = cowboy_router:compile([{'_', [
    {"/ws", posipaki_ws_cowboy_handler, #{actor => my_actor, workers => []}}
]}]),
cowboy:start_clear(my_http, [{port, 8095}], #{env => #{dispatch => Dispatch}}).
```

The handler owns the medium; the session owns the protocol, the process table
and the actors.  MIT licensed; part of
[posipaki-beam](https://github.com/muromec/posipaki-beam).
