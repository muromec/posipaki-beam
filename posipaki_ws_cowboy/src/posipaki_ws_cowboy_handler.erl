%% A cowboy WebSocket route that speaks posipaki's wire through the
%% transport-agnostic session in posipaki_ws_conn.  The handler owns the
%% medium; the session owns the protocol and the process table.
%%
%% Route it with the actor it serves:
%%
%%   {"/ws", posipaki_ws_cowboy_handler, #{actor => my_actor, workers => []}}
-module(posipaki_ws_cowboy_handler).
-behaviour(cowboy_websocket).

-export([init/2, websocket_init/1, websocket_handle/2, websocket_info/2, terminate/3]).

init(Req, Opts) ->
    Actor = maps:get(actor, Opts),
    Workers = maps:get(workers, Opts, []),
    {cowboy_websocket, Req, #{actor => Actor, workers => Workers},
     #{idle_timeout => infinity, max_frame_size => 1048576}}.

websocket_init(#{actor := Actor, workers := Workers} = State) ->
    put(posipaki_out, []),
    Session = posipaki_ws_conn:start(Actor, Workers, fun queue/1),
    {frames(), State#{session => Session}}.

websocket_handle({text, Data}, #{session := Session, workers := Workers} = State) ->
    case posipaki_ws_conn:text(Session, Data, Workers) of
        {ok, Session2} ->
            {frames(), State#{session => Session2}};
        stop ->
            {[{close, 1000, <<>>} | frames()], State}
    end;
websocket_handle(_Frame, State) ->
    {frames(), State}.

websocket_info(Info, #{session := Session, workers := Workers} = State) ->
    case posipaki_ws_conn:info(Session, Workers, Info) of
        {ok, Session2} ->
            {frames(), State#{session => Session2}};
        stop ->
            {[{close, 1000, <<>>} | frames()], State}
    end.

terminate(_Reason, _Req, _State) ->
    ok.

%% The session sends synchronously; the frames are collected here and handed
%% back to cowboy in the return value of the callback.
queue(Bin) ->
    put(posipaki_out, [Bin | get(posipaki_out)]).

frames() ->
    Frames = lists:reverse(get(posipaki_out)),
    put(posipaki_out, []),
    [{text, Frame} || Frame <- Frames].
