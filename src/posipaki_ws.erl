%% A minimal posipaki remote server, in Erlang, over the ws/json.v1 seam.
%%
%% It speaks the server half of posipaki's remote protocol: one WebSocket,
%% one JSON frame per message, one process served at id 0.  The actor behind
%% it is a callback module (see demo_counter.erl); this file carries only the
%% wire.
%%
%% What it answers:
%%   $proto  json.v1, both ways
%%   $init   the far side's args, and the name it calls this end
%%   $tune   which of state/message/exit the far side wants
%%   $msg    a message to the served process
%%   $stop   end the session
%% and what it says:
%%   $r.methods  [] (no reflection surface)
%%   $state      the actor's public state
%%   $msg        what the actor emits
%%   $exit       when the session ends

-module(posipaki_ws).
-export([start/0, start/1]).

-define(WS_GUID, <<"258EAFA5-E914-47DA-95CA-C5AB0DC85B11">>).
-define(TICK_MS, 2000).

-record(st, {
    sock,
    actor,
    astate,
    phase = proto,          %% proto | init | serving
    root_name = <<"live">>,
    kinds = #{},            %% stream kind => true
    paused = false,
    buf = <<>>,
    args = #{}
}).

start() -> start(#{port => 8099}).

start(Opts) ->
    Port = maps:get(port, Opts, 8099),
    Actor = maps:get(actor, Opts, demo_counter),
    {ok, Listen} = gen_tcp:listen(Port, [
        binary,
        {packet, raw},
        {active, false},
        {reuseaddr, true},
        {ip, {127, 0, 0, 1}}
    ]),
    io:format("posipaki_ws: ws://127.0.0.1:~p~n", [Port]),
    spawn_link(fun() -> accept(Listen, Actor) end),
    {ok, Listen}.

accept(Listen, Actor) ->
    case gen_tcp:accept(Listen) of
        {ok, Sock} ->
            Pid = spawn(fun() -> session_start(Sock, Actor) end),
            ok = gen_tcp:controlling_process(Sock, Pid),
            Pid ! go,
            accept(Listen, Actor);
        {error, closed} ->
            ok
    end.

session_start(Sock, Actor) ->
    receive
        go -> session(Sock, Actor)
    end.

session(Sock, Actor) ->
    case upgrade(Sock) of
        {ok, _Headers} ->
            send_json(Sock, #{<<"$proto">> => <<"json.v1">>}),
            erlang:send_after(?TICK_MS, self(), tick),
            inet:setopts(Sock, [{active, true}]),
            loop(#st{sock = Sock, actor = Actor});
        {error, Why} ->
            io:format("posipaki_ws: upgrade refused: ~p~n", [Why]),
            gen_tcp:close(Sock)
    end.

%% ── the HTTP upgrade ───────────────────────────────────────────────────────

upgrade(Sock) ->
    case read_headers(Sock, <<>>) of
        {ok, Request} ->
            case header(<<"sec-websocket-key">>, Request) of
                undefined ->
                    gen_tcp:send(Sock, <<"HTTP/1.1 400 Bad Request\r\nconnection: close\r\n\r\n">>),
                    {error, no_key};
                Key ->
                    Accept = base64:encode(crypto:hash(sha, <<Key/binary, ?WS_GUID/binary>>)),
                    Response = [
                        <<"HTTP/1.1 101 Switching Protocols\r\n">>,
                        <<"upgrade: websocket\r\n">>,
                        <<"connection: Upgrade\r\n">>,
                        <<"sec-websocket-accept: ">>, Accept, <<"\r\n\r\n">>
                    ],
                    ok = gen_tcp:send(Sock, Response),
                    {ok, Request}
            end;
        {error, Why} ->
            {error, Why}
    end.

read_headers(Sock, Acc) when byte_size(Acc) < 16384 ->
    case binary:match(Acc, <<"\r\n\r\n">>) of
        {Pos, 4} ->
            {ok, binary:part(Acc, 0, Pos)};
        nomatch ->
            case gen_tcp:recv(Sock, 0, 5000) of
                {ok, Data} -> read_headers(Sock, <<Acc/binary, Data/binary>>);
                {error, Why} -> {error, Why}
            end
    end;
read_headers(_Sock, _Acc) ->
    {error, headers_too_large}.

%% One header of an HTTP request, its name lowercased.
header(Name, Request) ->
    header_lines(Name, binary:split(Request, <<"\r\n">>, [global])).

header_lines(_Name, []) ->
    undefined;
header_lines(Name, [Line | Rest]) ->
    case binary:split(Line, <<":">>) of
        [K, V] ->
            case string:lowercase(K) of
                Name -> trim(V);
                _ -> header_lines(Name, Rest)
            end;
        _ ->
            header_lines(Name, Rest)
    end.

trim(Bin) ->
    string:trim(Bin, both, [32, 9]).

%% ── the frame loop ─────────────────────────────────────────────────────────

loop(St) ->
    case parse_frame(St#st.buf) of
        {ok, Op, Payload, Rest} ->
            case ws_frame(Op, Payload, St#st{buf = Rest}) of
                {ok, St2} -> loop(St2);
                stop -> ws_close(St)
            end;
        more ->
            receive
                {tcp, _Sock, Data} ->
                    loop(St#st{buf = <<(St#st.buf)/binary, Data/binary>>});
                {tcp_closed, _Sock} ->
                    ok;
                {tcp_error, _Sock, _} ->
                    ok;
                tick ->
                    case on_tick(St) of
                        {ok, St2} -> loop(St2);
                        stop -> ws_close(St)
                    end
            end
    end.

%% ── WebSocket frames ───────────────────────────────────────────────────────

parse_frame(<<_Fin:1, _Rsv:3, Op:4, _Mask:1, 0:7, Rest/binary>>) ->
    {ok, Op, <<>>, Rest};
parse_frame(<<_Fin:1, _Rsv:3, Op:4, Mask:1, 126:7, Len:16/big, Rest/binary>>) ->
    payload(Op, Mask, Len, Rest);
parse_frame(<<_Fin:1, _Rsv:3, Op:4, Mask:1, 127:7, Len:64/big, Rest/binary>>) ->
    payload(Op, Mask, Len, Rest);
parse_frame(<<_Fin:1, _Rsv:3, Op:4, Mask:1, Len:7, Rest/binary>>) ->
    payload(Op, Mask, Len, Rest);
parse_frame(_) ->
    more.

payload(Op, 1, Len, Rest) when byte_size(Rest) >= 4 + Len ->
    <<MaskKey:4/binary, Masked:Len/binary, Tail/binary>> = Rest,
    {ok, Op, unmask(Masked, MaskKey), Tail};
payload(Op, 0, Len, Rest) when byte_size(Rest) >= Len ->
    <<Data:Len/binary, Tail/binary>> = Rest,
    {ok, Op, Data, Tail};
payload(_Op, _Mask, _Len, _Rest) ->
    more.

unmask(Data, Key) ->
    unmask(Data, Key, <<>>).
unmask(<<>>, _Key, Acc) -> Acc;
unmask(<<Byte, Rest/binary>>, <<K, KeyRest/binary>>, Acc) ->
    unmask(Rest, <<KeyRest/binary, K>>, <<Acc/binary, (Byte bxor K)>>).

ws_frame(8, _Payload, St) ->          %% close
    _ = ws_send(St#st.sock, 8, <<>>),
    stop;
ws_frame(9, Payload, St) ->           %% ping
    _ = ws_send(St#st.sock, 10, Payload),
    {ok, St};
ws_frame(10, _Payload, St) ->         %% pong
    {ok, St};
ws_frame(1, Payload, St) ->           %% text
    handle_json(Payload, St);
ws_frame(_Op, _Payload, St) ->        %% binary and the rest: nothing here
    {ok, St}.

ws_send(Sock, Op, Payload) ->
    Len = byte_size(Payload),
    Header =
        if
            Len < 126 -> <<1:1, 0:3, Op:4, 0:1, Len:7>>;
            Len < 65536 -> <<1:1, 0:3, Op:4, 0:1, 126:7, Len:16/big>>;
            true -> <<1:1, 0:3, Op:4, 0:1, 127:7, Len:64/big>>
        end,
    gen_tcp:send(Sock, [Header, Payload]).

ws_close(St) ->
    _ = ws_send(St#st.sock, 8, <<>>),
    gen_tcp:close(St#st.sock).

%% ── the protocol ───────────────────────────────────────────────────────────

handle_json(Payload, St) ->
    try json:decode(Payload) of
        Frame when is_map(Frame) -> dispatch(Frame, St);
        _Other -> bad(<<"a frame is one JSON object">>, St)
    catch
        _:_ -> bad(<<"the frame was not JSON">>, St)
    end.

bad(Reason, St) ->
    send_json(St#st.sock, #{<<"$bad">> => #{<<"reason">> => Reason}}),
    {ok, St}.

dispatch(Frame, #st{phase = proto} = St) ->
    case maps:get(<<"$proto">>, Frame, undefined) of
        <<"json.v1">> -> {ok, St#st{phase = init}};
        Other ->
            send_json(St#st.sock, #{<<"$error">> => <<"expected $proto json.v1">>}),
            io:format("posipaki_ws: peer spoke ~p~n", [Other]),
            stop
    end;
dispatch(Frame, #st{phase = init} = St) ->
    case maps:get(<<"$init">>, Frame, undefined) of
        Init when is_map(Init) ->
            Args = maps:without([<<"rootName">>, <<"parentName">>, <<"parentIdName">>], Init),
            RootName = maps:get(<<"rootName">>, Init, <<"live">>),
            Actor = St#st.actor,
            AState = Actor:init(Args),
            %% The root crossed: it is numbered, and what it can answer is said
            %% before anything about it.  There is no reflection surface here.
            send_json(St#st.sock, #{<<"$r.methods">> => [], <<"to">> => 0}),
            {ok, St#st{phase = serving, astate = AState, args = Args, root_name = RootName}};
        _ ->
            bad(<<"expected $init">>, St)
    end;
dispatch(Frame, #st{phase = serving} = St) ->
    case maps:get(<<"to">>, Frame, undefined) of
        0 -> control(Frame, St);
        _ -> {ok, St}
    end.

control(Frame, St) ->
    case {maps:is_key(<<"$tune">>, Frame), maps:is_key(<<"$msg">>, Frame),
          maps:is_key(<<"$stop">>, Frame), maps:is_key(<<"$pause">>, Frame),
          maps:is_key(<<"$resume">>, Frame)} of
        {true, _, _, _, _} -> tune(Frame, St);
        {_, true, _, _, _} -> message(Frame, St);
        {_, _, true, _, _} -> stop_session(St);
        {_, _, _, true, _} -> {ok, St#st{paused = true}};
        {_, _, _, _, true} -> {ok, St#st{paused = false}};
        _ -> {ok, St}
    end.

tune(Frame, St) ->
    Body = maps:get(<<"$tune">>, Frame, #{}),
    Streams = maps:get(<<"streams">>, Body, []),
    Kinds = maps:from_list([{K, true} || K <- Streams]),
    St2 = St#st{kinds = Kinds},
    case maps:is_key(<<"state">>, Kinds) of
        true -> say_state(St2);
        false -> {ok, St2}
    end.

message(_Frame, #st{paused = true} = St) ->
    {ok, St};
message(Frame, St) ->
    Body = maps:get(<<"body">>, maps:get(<<"$msg">>, Frame, #{}), #{}),
    Actor = St#st.actor,
    Result = try Actor:handle(Body, St#st.astate) catch _:_ -> error end,
    case Result of
        {NewState, Msgs} when is_map(NewState), is_list(Msgs) ->
            St2 = St#st{astate = NewState},
            lists:foreach(fun(M) -> say_message(M, St2) end, Msgs),
            case NewState =:= St#st.astate of
                true -> {ok, St2};
                false -> maybe_state(St2)
            end;
        _Other ->
            say_message(#{<<"type">> => <<"ERROR">>, <<"reason">> => <<"the actor refused the message">>}, St),
            {ok, St}
    end.

on_tick(St) ->
    erlang:send_after(?TICK_MS, self(), tick),
    case St#st.phase =:= serving andalso maps:is_key(<<"message">>, St#st.kinds)
         andalso not St#st.paused of
        true ->
            Tick = try St#st.actor:tick(St#st.astate) catch _:_ -> error end,
            case Tick of
                {NewState, Msgs} when is_map(NewState), is_list(Msgs) ->
                    St2 = St#st{astate = NewState},
                    lists:foreach(fun(M) -> say_message(M, St2) end, Msgs),
                    maybe_state(St2);
                _ -> {ok, St}
            end;
        false ->
            {ok, St}
    end.

stop_session(St) ->
    case maps:is_key(<<"exit">>, St#st.kinds) of
        true ->
            Public = (St#st.actor):public(St#st.astate),
            send_json(St#st.sock, #{<<"$exit">> => #{<<"code">> => 0, <<"state">> => Public},
                                    <<"to">> => 0});
        false -> ok
    end,
    stop.

maybe_state(St) ->
    case maps:is_key(<<"state">>, St#st.kinds) of
        true -> say_state(St);
        false -> {ok, St}
    end.

say_state(St) ->
    Public = (St#st.actor):public(St#st.astate),
    send_json(St#st.sock, #{<<"$state">> => Public, <<"to">> => 0}),
    {ok, St}.

say_message(Body, St) ->
    send_json(St#st.sock, #{
        <<"$msg">> => #{<<"fromName">> => St#st.root_name, <<"body">> => Body},
        <<"to">> => 0
    }).

send_json(Sock, Frame) ->
    ws_send(Sock, 1, iolist_to_binary(json:encode(Frame))).
