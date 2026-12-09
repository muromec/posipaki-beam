%% One connection: the WebSocket upgrade and the server half of ws/json.v1.
%%
%% The connection serves a root actor at id 0 and any workers its listener
%% configured at the even ids above it.  Both kinds are posipaki_actor modules;
%% the root is one, each worker is one.
%%
%% Process references cross this way, and the parity says whose they are: the
%% server numbers even, the client odd, so an id names one process on the whole
%% connection.  A process of ours crosses as `{"$p":{"id":Id,"pname":Name}}` and
%% frames addressed to that id come back here; a reference from the client is
%% kept as `{far, Id, Pname}` and a frame to it goes out as `$msg`.
%%
%% An actor hands a worker over by putting `{hand_out, Name}` in a value, and
%% sends to a process the far side handed it with `{send_to, Ref, Body}` in its
%% list of messages.

-module(posipaki_ws_conn).
-export([starting/4]).

-define(WS_GUID, <<"258EAFA5-E914-47DA-95CA-C5AB0DC85B11">>).
-define(MAX_FRAME, 1048576).
-define(HANDSHAKE_MS, 15000).

-record(proc, {
    id,
    name,
    module,
    state,
    kind = actor,           %% actor | {bare, Pid}
    kinds = #{},            %% stream kind => true
    paused = false
}).

-record(st, {
    sock,
    root,                   %% #proc{} at id 0
    mine = #{},             %% id => #proc{} (the root and everything numbered)
    workers = #{},          %% name => #proc{}, numbered when first handed out
    theirs = #{},           %% id => {far, Id, Pname}
    next_id = 2,
    announced = #{},        %% id => true: what this connection has said it can answer
    pids = #{},             %% pid => id: a pid handed out once keeps its number
    subs = #{},             %% {local, Id} | {far, Id} => [pid()]
    far_state = #{},        %% Id => the state a far process last published
    waiters = #{},          %% Id => [{From, Ref}]: who waits for a far state
    phase = proto,          %% proto | init | serving
    buf = <<>>
}).

%% Spawned by the acceptor, which then hands the socket over and says `go`.
starting(Sock, Actor, Workers, Admit) ->
    receive
        go -> session(Sock, Actor, Workers, Admit)
    end.

session(Sock, Actor, Workers, Admit) ->
    %% The connection outlives the processes it serves: a linked actor that
    %% dies must not take the session with it.
    process_flag(trap_exit, true),
    case upgrade(Sock, Admit) of
        {ok, _Headers} ->
            send_json(Sock, #{<<"$proto">> => <<"json.v1">>}),
            erlang:send_after(?HANDSHAKE_MS, self(), posipaki_handshake_timeout),
            inet:setopts(Sock, [{active, true}]),
            loop(#st{sock = Sock, root = #proc{id = 0, module = Actor, state = undefined},
                      mine = #{0 => #proc{id = 0, module = Actor, state = undefined}},
                      next_id = 2},
                 Workers);
        {error, Why} ->
            io:format("posipaki_ws: upgrade refused: ~p~n", [Why]),
            gen_tcp:close(Sock)
    end.

%% ── the HTTP upgrade ───────────────────────────────────────────────────────

upgrade(Sock, Admit) ->
    case read_headers(Sock, <<>>) of
        {ok, Request} ->
            case header(<<"sec-websocket-key">>, Request) of
                undefined ->
                    gen_tcp:send(Sock, <<"HTTP/1.1 400 Bad Request\r\nconnection: close\r\n\r\n">>),
                    {error, no_key};
                Key ->
                    case allowed(Admit, Request) of
                        true -> upgrade_reply(Sock, Key, Request);
                        false ->
                            gen_tcp:send(Sock, <<"HTTP/1.1 403 Forbidden\r\nconnection: close\r\n\r\n">>),
                            {error, denied}
                    end
            end;
        {error, Why} ->
            {error, Why}
    end.

upgrade_reply(Sock, Key, Request) ->
    Accept = base64:encode(crypto:hash(sha, <<Key/binary, ?WS_GUID/binary>>)),
    Response = [
        <<"HTTP/1.1 101 Switching Protocols\r\n">>,
        <<"upgrade: websocket\r\n">>,
        <<"connection: Upgrade\r\n">>,
        <<"sec-websocket-accept: ">>, Accept, <<"\r\n\r\n">>
    ],
    ok = gen_tcp:send(Sock, Response),
    {ok, Request}.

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

headers(Request) ->
    lists:foldl(
        fun(Line, Acc) ->
            case binary:split(Line, <<":">>) of
                [Key, Value] -> maps:put(string:lowercase(trim(Key)), trim(Value), Acc);
                _ -> Acc
            end
        end,
        #{},
        binary:split(Request, <<"\r\n">>, [global])
    ).

allowed(Admit, Request) when is_function(Admit, 1) ->
    Admit(headers(Request)) =:= ok;
allowed({Mod, Fun}, Request) when is_atom(Mod), is_atom(Fun) ->
    case code:ensure_loaded(Mod) of
        {module, Mod} -> Mod:Fun(headers(Request)) =:= ok;
        _ -> false
    end;
allowed(_Admit, _Request) ->
    false.

%% ── the frame loop ─────────────────────────────────────────────────────────

%% The worker table is session state, made with the root's own start.
loop(St, Workers) ->
    case parse_frame(St#st.buf) of
        {ok, Op, Payload, Rest} ->
            case ws_frame(Op, Payload, St#st{buf = Rest}, Workers) of
                {ok, St2} -> loop(St2, Workers);
                stop -> ws_close(St)
            end;
        {too_large, _Len} ->
            send_json(St#st.sock, #{<<"$error">> => <<"frame too large">>}),
            ws_close(St);
        more ->
            receive
                posipaki_handshake_timeout ->
                    case St#st.phase of
                        serving ->
                            loop(St, Workers);
                        _ ->
                            send_json(St#st.sock,
                                      #{<<"$error">> => <<"no protocol or init frame in time">>}),
                            ws_close(St)
                    end;
                {'EXIT', _Pid, _Reason} ->
                    %% A linked process died; the monitor on anything handed out
                    %% is what tells the far side, not this.
                    loop(St, Workers);
                {tcp, _Sock, Data} ->
                    loop(St#st{buf = <<(St#st.buf)/binary, Data/binary>>}, Workers);
                {tcp_closed, _Sock} ->
                    ok;
                {tcp_error, _Sock, _} ->
                    ok;
                {'DOWN', _Mon, process, _Pid, Reason} ->
                    case [P || P <- maps:values(St#st.mine),
                               P#proc.kind =:= {bare, _Pid}] of
                        [] -> loop(St, Workers);
                        [Proc | _] ->
                            St1 = case maps:is_key(<<"exit">>, Proc#proc.kinds) of
                                true ->
                                    Code = case Reason of normal -> 0; shutdown -> 0; _ -> 1 end,
                                    send_json(St#st.sock, #{
                                        <<"$exit">> => #{<<"code">> => Code, <<"state">> => null},
                                        <<"to">> => Proc#proc.id}),
                                    St;
                                false -> St
                            end,
                            _ = notify_exit(Proc#proc.id, 0, St1),
                            loop(St1#st{
                                mine = maps:remove(Proc#proc.id, St1#st.mine),
                                announced = maps:remove(Proc#proc.id, St1#st.announced),
                                pids = remove_pid(_Pid, St1#st.pids)
                            }, Workers)
                    end;
                {posipaki_send, {far, Id, _Pname}, Body} ->
                    {Body2, St2} = encode_value(Body, St),
                    loop(say_message(Id, Body2, St2, Workers), Workers);
                {posipaki_call, From, Ref, {lookup, Name}} ->
                    {Id, St1} = hand_out(Name, St),
                    Answer = case Id of
                        undefined -> {error, no_such_worker};
                        _ -> {ok, Id, Name}
                    end,
                    From ! {Ref, Answer},
                    loop(St1, Workers);
                {posipaki_call, From, Ref, {state_local, Id}} ->
                    Answer = case maps:get(Id, St#st.mine, none) of
                        #proc{kind = actor, state = S, module = M} -> {ok, M:public(S)};
                        #proc{kind = {bare, _}} -> {ok, null};
                        none -> {error, no_such_process}
                    end,
                    From ! {Ref, Answer},
                    loop(St, Workers);
                {posipaki_call, From, Ref, {state_far, Id}} ->
                    case maps:get(Id, St#st.far_state, undefined) of
                        undefined ->
                            send_json(St#st.sock, #{<<"$tune">> =>
                                #{<<"streams">> => [<<"state">>]}, <<"to">> => Id}),
                            St1 = St#st{waiters = add_waiter(Id, {From, Ref}, St#st.waiters)},
                            loop(St1, Workers);
                        State ->
                            From ! {Ref, {ok, State}},
                            loop(St, Workers)
                    end;
                {posipaki_send_local, Id, Body} ->
                    case deliver(Id, <<"local">>, Body, St, Workers) of
                        {ok, St1, W} -> loop(St1, W);
                        stop -> ws_close(St)
                    end;
                {posipaki_subscribe, Key, Pid} ->
                    loop(subscribe(Key, Pid, St), Workers);
                {posipaki_unsubscribe, Key, Pid} ->
                    loop(unsubscribe(Key, Pid, St), Workers);
                {posipaki_stop_local, Id} ->
                    case stop_proc(Id, St, Workers) of
                        {ok, St1, W} -> loop(St1, W);
                        stop -> ws_close(St)
                    end;
                {posipaki_stop_far, Id, _Pname} ->
                    send_json(St#st.sock, #{<<"$stop">> => #{}, <<"to">> => Id}),
                    loop(St, Workers);
                {posipaki_info, Message} ->
                    case actor_info(0, Message, St, Workers) of
                        {ok, St1, W} -> loop(St1, W);
                        stop -> ws_close(St)
                    end;
                {posipaki_info, Id, Message} ->
                    case actor_info(Id, Message, St, Workers) of
                        {ok, St1, W} -> loop(St1, W);
                        stop -> ws_close(St)
                    end
            end
    end.

%% ── WebSocket frames ───────────────────────────────────────────────────────

parse_frame(<<_Fin:1, _Rsv:3, Op:4, _Mask:1, 0:7, Rest/binary>>) ->
    {ok, Op, <<>>, Rest};
parse_frame(<<_Fin:1, _Rsv:3, Op:4, Mask:1, 126:7, Len:16/big, Rest/binary>>) ->
    capped(Op, Mask, Len, Rest);
parse_frame(<<_Fin:1, _Rsv:3, Op:4, Mask:1, 127:7, Len:64/big, Rest/binary>>) ->
    capped(Op, Mask, Len, Rest);
parse_frame(<<_Fin:1, _Rsv:3, Op:4, Mask:1, Len:7, Rest/binary>>) ->
    payload(Op, Mask, Len, Rest);
parse_frame(_) ->
    more.

capped(Op, Mask, Len, Rest) when Len =< ?MAX_FRAME ->
    payload(Op, Mask, Len, Rest);
capped(_Op, _Mask, Len, _Rest) ->
    {too_large, Len}.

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

ws_frame(8, _Payload, St, _Workers) ->          %% close
    _ = ws_send(St#st.sock, 8, <<>>),
    stop;
ws_frame(9, Payload, St, _Workers) ->           %% ping
    _ = ws_send(St#st.sock, 10, Payload),
    {ok, St};
ws_frame(10, _Payload, St, _Workers) ->         %% pong
    {ok, St};
ws_frame(1, Payload, St, Workers) ->            %% text
    case handle_json(Payload, St, Workers) of
        {ok, St2, _W} -> {ok, St2};
        stop -> stop
    end;
ws_frame(_Op, _Payload, St, _Workers) ->        %% binary and the rest: nothing here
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

handle_json(Payload, St, Workers) ->
    try json:decode(Payload) of
        Frame when is_map(Frame) -> dispatch(Frame, St, Workers);
        _Other -> bad(<<"a frame is one JSON object">>, St, Workers)
    catch
        _:_ -> bad(<<"the frame was not JSON">>, St, Workers)
    end.

bad(Reason, St, Workers) ->
    send_json(St#st.sock, #{<<"$bad">> => #{<<"reason">> => Reason}}),
    {ok, St, Workers}.

dispatch(Frame, #st{phase = proto} = St, Workers) ->
    case maps:get(<<"$proto">>, Frame, undefined) of
        <<"json.v1">> -> {ok, St#st{phase = init}, Workers};
        Other ->
            send_json(St#st.sock, #{<<"$error">> => <<"expected $proto json.v1">>}),
            io:format("posipaki_ws: peer spoke ~p~n", [Other]),
            stop
    end;
dispatch(Frame, #st{phase = init} = St0, Workers) ->
    case maps:get(<<"$init">>, Frame, undefined) of
        Init when is_map(Init) ->
            Args = maps:without([<<"rootName">>, <<"parentName">>, <<"parentIdName">>], Init),
            RootName = maps:get(<<"rootName">>, Init, <<"live">>),
            %% The workers are this connection's, spawned with the root.
            St1 = spawn_workers(Workers, St0),
            Root = (St1#st.root)#proc{name = RootName},
            {ok, RootState} = (Root#proc.module):init(Args),
            Root2 = Root#proc{state = RootState},
            St = St1#st{root = Root2, mine = maps:put(0, Root2, St1#st.mine),
                        announced = #{0 => true}},
            %% The root crossed: it is numbered, and what it can answer is said
            %% before anything about it.
            send_json(St#st.sock,
                      #{<<"$r.methods">> => methods_for(Root2#proc.module), <<"to">> => 0}),
            {ok, St#st{phase = serving}, Workers};
        _ ->
            bad(<<"expected $init">>, St0, Workers)
    end;
dispatch(Frame, #st{phase = serving} = St, Workers) ->
    case reflection_call(Frame, St, Workers) of
        none ->
            case maps:get(<<"to">>, Frame, undefined) of
                undefined -> {ok, St, Workers};
                To -> control(To, Frame, St, Workers)
            end;
        Answer ->
            Answer
    end.

control(To, Frame, St, Workers) ->
    case maps:get(To, St#st.theirs, none) of
        none -> control_local(To, Frame, St, Workers);
        {far, Id, _Pname} -> control_far(Id, Frame, St, Workers)
    end.

%% A frame about a process the far side holds: its messages, its state, its end.
control_far(Id, Frame, St, Workers) ->
    Key = {far, Id},
    case maps:is_key(<<"$release">>, Frame) of
        true ->
            {ok, St#st{
                theirs = maps:remove(Id, St#st.theirs),
                far_state = maps:remove(Id, St#st.far_state),
                subs = maps:remove(Key, St#st.subs)
            }, Workers};
        false ->
            control_far_rest(Id, Key, Frame, St, Workers)
    end.

control_far_rest(Id, Key, Frame, St, Workers) ->
    case maps:is_key(<<"$msg">>, Frame) of
        true ->
            Body = maps:get(<<"body">>, maps:get(<<"$msg">>, Frame, #{}), #{}),
            {Body2, St1} = decode_value(Body, St),
            notify(Key, {message, Body2}, St1),
            {ok, St1, Workers};
        false ->
            case maps:is_key(<<"$state">>, Frame) of
                true ->
                    State = maps:get(<<"$state">>, Frame, #{}),
                    St1 = St#st{far_state = maps:put(Id, State, St#st.far_state)},
                    notify(Key, {state, State}, St1),
                    answer_waiters(Id, State, St1),
                    {ok, St1#st{waiters = maps:remove(Id, St1#st.waiters)}, Workers};
                false ->
                    case maps:is_key(<<"$exit">>, Frame) of
                        true ->
                            Exit = maps:get(<<"$exit">>, Frame, #{}),
                            Code = maps:get(<<"code">>, Exit, 0),
                            notify(Key, {exit, Code}, St),
                            {ok, St#st{
                                theirs = maps:remove(Id, St#st.theirs),
                                far_state = maps:remove(Id, St#st.far_state),
                                subs = maps:remove(Key, St#st.subs)
                            }, Workers};
                        false ->
                            {ok, St, Workers}
                    end
            end
    end.

control_local(To, Frame, St, Workers) ->
    case maps:is_key(<<"$release">>, Frame) of
        true -> release(To, St, Workers);
        false -> control_local_rest(To, Frame, St, Workers)
    end.

control_local_rest(To, Frame, St, Workers) ->
    case maps:is_key(<<"$tune">>, Frame) of
        true -> tune(To, Frame, St, Workers);
        false ->
            case maps:is_key(<<"$msg">>, Frame) of
                true -> message(To, Frame, St, Workers);
                false ->
                    case maps:is_key(<<"$stop">>, Frame) of
                        true -> stop_proc(To, St, Workers);
                        false ->
                            case maps:is_key(<<"$pause">>, Frame) of
                                true -> pause(To, true, St, Workers);
                                false ->
                                    case maps:is_key(<<"$resume">>, Frame) of
                                        true -> pause(To, false, St, Workers);
                                        false -> {ok, St, Workers}
                                    end
                            end
                    end
            end
    end.

tune(To, Frame, St, Workers) ->
    case fetch(To, St) of
        none ->
            {ok, St, Workers};
        Proc ->
            Body = maps:get(<<"$tune">>, Frame, #{}),
            Streams = maps:get(<<"streams">>, Body, []),
            Proc2 = Proc#proc{kinds = maps:from_list([{K, true} || K <- Streams])},
            St2 = store(Proc2, St),
            case Proc2#proc.kind =/= actor of
                true ->
                    maybe_bare_state(Proc2, St2, Workers);
                false ->
                    case maps:is_key(<<"state">>, Proc2#proc.kinds) of
                        true -> say_state(Proc2, St2, Workers);
                        false -> {ok, St2, Workers}
                    end
            end
    end.

message(To, Frame, St, Workers) ->
    Msg = maps:get(<<"$msg">>, Frame, #{}),
    deliver(To, maps:get(<<"fromName">>, Msg, <<"remote">>),
            maps:get(<<"body">>, Msg, #{}), St, Workers).

%% Put one message into one process, from the wire or from an Erlang handle.
deliver(To, From, Body0, St, Workers) ->
    case fetch(To, St) of
        none ->
            {ok, St, Workers};
        #proc{paused = true} ->
            {ok, St, Workers};
        #proc{kind = {bare, Pid}} ->
            {Body, St1} = decode_value(Body0, St),
            posipaki_bare:send(Pid, self(), From, Body),
            {ok, St1, Workers};
        Proc ->
            {Body, St1} = decode_value(Body0, St),
            Result = try (Proc#proc.module):handle_cast(Body, Proc#proc.state)
                     catch _:_ -> error end,
            case Result of
                {noreply, NewState} ->
                    changed(Proc, NewState, [], St1, Workers);
                {noreply, NewState, Emitted} when is_list(Emitted) ->
                    changed(Proc, NewState, Emitted, St1, Workers);
                _Other ->
                    say_message(To, #{<<"type">> => <<"ERROR">>,
                                      <<"reason">> => <<"the actor refused the message">>},
                                St1, Workers),
                    {ok, St1, Workers}
            end
    end.

%% The far side let an id go: forget it, and do not stop anything.  The root is
%% never let go of by either side.
release(0, St, Workers) ->
    {ok, St, Workers};
release(To, St, Workers) ->
    case maps:get(To, St#st.mine, none) of
        none ->
            {ok, St#st{
                theirs = maps:remove(To, St#st.theirs),
                far_state = maps:remove(To, St#st.far_state),
                subs = maps:remove({far, To}, St#st.subs)
            }, Workers};
        Proc ->
            Pids = case Proc#proc.kind of
                {bare, Pid} -> remove_pid(Pid, St#st.pids);
                _ -> St#st.pids
            end,
            {ok, St#st{
                mine = maps:remove(To, St#st.mine),
                workers = maps:remove(Proc#proc.name, St#st.workers),
                announced = maps:remove(To, St#st.announced),
                subs = maps:remove({local, To}, St#st.subs),
                pids = Pids
            }, Workers}
    end.

pause(To, Paused, St, Workers) ->
    case fetch(To, St) of
        none ->
            {ok, St, Workers};
        #proc{kind = {bare, Pid}} = Proc ->
            case Paused of
                true -> posipaki_bare:suspend(Pid);
                false -> posipaki_bare:resume(Pid)
            end,
            {ok, store(Proc#proc{paused = Paused}, St), Workers};
        Proc ->
            {ok, store(Proc#proc{paused = Paused}, St), Workers}
    end.

stop_proc(To, St, Workers) ->
    case fetch(To, St) of
        none ->
            {ok, St, Workers};
        #proc{kind = {bare, Pid}} ->
            posipaki_bare:stop(Pid),   %% the monitor says the end
            {ok, St, Workers};
        Proc ->
            St1 = case maps:is_key(<<"exit">>, Proc#proc.kinds) of
                true ->
                    Public = (Proc#proc.module):public(Proc#proc.state),
                    send_json(St#st.sock, #{<<"$exit">> => #{<<"code">> => 0, <<"state">> => Public},
                                            <<"to">> => To}),
                    St;
                false -> St
            end,
            _ = notify_exit(To, 0, St1),
            case To of
                0 ->
                    stop;                              % the root's end is the session's
                _ ->
                    Name = Proc#proc.name,
                    {ok, St1#st{
                        mine = maps:remove(To, St1#st.mine),
                        workers = maps:remove(Name, St1#st.workers)
                    }, Workers}
            end
    end.

fetch(To, St) ->
    maps:get(To, St#st.mine, none).

store(Proc, St) ->
    St#st{mine = maps:put(Proc#proc.id, Proc, St#st.mine),
          root = case Proc#proc.id of 0 -> Proc; _ -> St#st.root end}.

%% ── workers ────────────────────────────────────────────────────────────────

spawn_workers(Workers, St) ->
    lists:foldl(
        fun({Name, Mod}, StAcc) ->
            {ok, WState} = Mod:init(#{}),
            Proc = #proc{id = undefined, name = Name, module = Mod, state = WState},
            StAcc#st{workers = maps:put(Name, Proc, StAcc#st.workers)}
        end,
        St,
        Workers
    ).

%% A worker is numbered when it first crosses, like a pid: an id names a
%% process the far side has been told about, and one it never hears of costs
%% nothing.  The name keeps the number, so handing it out twice is one process.
hand_out(Name, St) ->
    case maps:get(Name, St#st.workers, undefined) of
        undefined ->
            {undefined, St};
        #proc{id = undefined} = Proc ->
            Id = St#st.next_id,
            Proc2 = Proc#proc{id = Id},
            {Id, St#st{
                next_id = Id + 2,
                mine = maps:put(Id, Proc2, St#st.mine),
                workers = maps:put(Name, Proc2, St#st.workers)
            }};
        #proc{id = Id} ->
            {Id, St}
    end.

%% A message the actor sent itself: it runs in this process, so the connection
%% receives its own timer messages and hands them back by id.
actor_info(Id, Message, St, Workers) ->
    case maps:get(Id, St#st.mine, none) of
        #proc{kind = actor, module = M, state = S} = Proc ->
            case erlang:function_exported(M, handle_info, 2) of
                true ->
                    Result = try M:handle_info(Message, S) catch _:_ -> error end,
                    case Result of
                        {noreply, NewState} ->
                            changed(Proc, NewState, [], St, Workers);
                        {noreply, NewState, Emitted} when is_list(Emitted) ->
                            changed(Proc, NewState, Emitted, St, Workers);
                        _ ->
                            {ok, St, Workers}
                    end;
                false ->
                    {ok, St, Workers}
            end;
        _ ->
            {ok, St, Workers}
    end.

remove_pid(Pid, Pids) ->
    maps:filter(fun(P, _Id) -> P =/= Pid end, Pids).

%% ── what an actor emits ────────────────────────────────────────────────────

emit_all(Proc, Emitted, St, Workers) ->
    lists:foldl(
        fun(Emission, StAcc) ->
            case Emission of
                {send_to, {far, Id, _Pname}, Body} ->
                    {Body2, St2} = encode_value(Body, StAcc),
                    say_message(Id, Body2, St2, Workers),
                    St2;
                Body when is_map(Body) ->
                    _ = notify({local, Proc#proc.id}, {message, Body}, StAcc),
                    case maps:is_key(<<"message">>, Proc#proc.kinds) of
                        true ->
                            {Body2, St2} = encode_value(Body, StAcc),
                            say_message(Proc#proc.id, Body2, St2, Workers),
                            St2;
                        false ->
                            StAcc
                    end;
                _Other ->
                    StAcc
            end
        end,
        St,
        Emitted
    ).

say_message(To, Body, St0, _Workers) ->
    send_json(St0#st.sock, #{
        <<"$msg">> => #{<<"fromName">> => from_name(To, St0), <<"body">> => Body},
        <<"to">> => To
    }),
    %% A process the frame carried has now crossed: say what it can answer,
    %% after the frame that named it.  The list is empty here, but the frame
    %% still belongs to the protocol.
    announce_in(Body, St0).

%% Announce a worker the frame just handed over, once.
announce_in(Value, St) when is_map(Value) ->
    St1 = case maps:get(<<"$p">>, Value, undefined) of
        #{<<"id">> := Id} when is_integer(Id), Id > 0, Id rem 2 =:= 0 ->
            case maps:is_key(Id, St#st.mine) andalso not maps:is_key(Id, St#st.announced) of
                true ->
                    Methods = case maps:get(Id, St#st.mine, none) of
                        #proc{module = M} -> methods_for(M);
                        none -> []
                    end,
                    send_json(St#st.sock, #{<<"$r.methods">> => Methods, <<"to">> => Id}),
                    St#st{announced = maps:put(Id, true, St#st.announced)};
                false ->
                    St
            end;
        _ ->
            St
    end,
    maps:fold(fun(_K, V, StAcc) -> announce_in(V, StAcc) end, St1, Value);
announce_in(Value, St) when is_list(Value) ->
    lists:foldl(fun(V, StAcc) -> announce_in(V, StAcc) end, St, Value);
announce_in(_Value, St) ->
    St.

from_name(To, St) ->
    case maps:get(To, St#st.mine, none) of
        #proc{name = Name} when Name =/= undefined -> Name;
        _ -> <<"live">>
    end.

maybe_state(#proc{kinds = Kinds} = Proc, St, Workers) ->
    case maps:is_key(<<"state">>, Kinds) of
        true -> say_state(Proc, St, Workers);
        false -> {ok, St, Workers}
    end.

say_state(Proc, St, Workers) ->
    Public = (Proc#proc.module):public(Proc#proc.state),
    send_json(St#st.sock, #{<<"$state">> => Public, <<"to">> => Proc#proc.id}),
    {ok, St, Workers}.

%% One message answered: store the fold, say what was emitted, and tell local
%% subscribers about the move.
changed(Proc, NewState, Emitted, St, Workers) ->
    Proc2 = Proc#proc{state = NewState},
    St2 = store(Proc2, St),
    St3 = emit_all(Proc2, Emitted, St2, Workers),
    case NewState =:= Proc#proc.state of
        true -> {ok, St3, Workers};
        false ->
            notify_state(Proc2, St3),
            maybe_state(Proc2, St3, Workers)
    end.

%% ── the handle API's half ──────────────────────────────────────────────────

subscribe({local, Id} = Key, Pid, St) ->
    St1 = St#st{subs = add_sub(Key, Pid, St#st.subs)},
    case maps:get(Id, St1#st.mine, none) of
        #proc{kind = actor, state = S, module = M} ->
            Pid ! {posipaki_event, Key, {state, M:public(S)}};
        _ ->
            ok
    end,
    St1;
subscribe({far, Id} = Key, Pid, St) ->
    send_json(St#st.sock, #{<<"$tune">> =>
        #{<<"streams">> => [<<"message">>, <<"state">>, <<"exit">>]},
        <<"to">> => Id}),
    St#st{subs = add_sub(Key, Pid, St#st.subs)};
subscribe(_Key, _Pid, St) ->
    St.

unsubscribe(Key, Pid, St) ->
    St#st{subs = remove_sub(Key, Pid, St#st.subs)}.

add_sub(Key, Pid, Subs) ->
    Current = maps:get(Key, Subs, []),
    case lists:member(Pid, Current) of
        true -> Subs;
        false -> maps:put(Key, Current ++ [Pid], Subs)
    end.

remove_sub(Key, Pid, Subs) ->
    case maps:get(Key, Subs, []) -- [Pid] of
        [] -> maps:remove(Key, Subs);
        Rest -> maps:put(Key, Rest, Subs)
    end.

notify(Key, Event, St) ->
    lists:foreach(
        fun(Pid) -> Pid ! {posipaki_event, Key, Event} end,
        maps:get(Key, St#st.subs, [])
    ).

notify_state(#proc{kind = actor, id = Id, state = S, module = M}, St) ->
    notify({local, Id}, {state, M:public(S)}, St);
notify_state(_Proc, _St) ->
    ok.

notify_exit(Id, Code, St) ->
    notify({local, Id}, {exit, Code}, St).

add_waiter(Id, Waiter, Waiters) ->
    maps:put(Id, maps:get(Id, Waiters, []) ++ [Waiter], Waiters).

answer_waiters(Id, State, St) ->
    lists:foreach(
        fun({From, Ref}) -> From ! {Ref, {ok, State}} end,
        maps:get(Id, St#st.waiters, [])
    ).

%% ── reflection: a call into a process this side serves ─────────────────────

methods_of(Mod) ->
    case erlang:function_exported(Mod, methods, 0) of
        true -> Mod:methods();
        false -> []
    end.

%% The two introspection methods belong to the connection, not to the actor:
%% it is the side that knows the tree and the published state.
methods_for(Mod) ->
    methods_of(Mod) ++ [
        <<"inspect.getTree">>, <<"inspect.getState">>,
        <<"inspect.find">>, <<"inspect.exit">>
    ].

reflection_call(Frame, St, Workers) ->
    case [K || K <- maps:keys(Frame), is_call_key(K)] of
        [Key | _] ->
            Name = binary:part(Key, 8, byte_size(Key) - 8),
            Body = maps:get(Key, Frame, #{}),
            answer_call(
                maps:get(<<"to">>, Frame, undefined),
                Name,
                maps:get(<<"seq">>, Body, 0),
                maps:get(<<"args">>, Body, []),
                St, Workers);
        [] ->
            none
    end.

is_call_key(<<"$r.call.", _/binary>>) -> true;
is_call_key(_) -> false.

result_key(Name) -> <<"$r.result.", Name/binary>>.

answer_call(To, Name, Seq, Args0, St, Workers) ->
    {Args, St1} = decode_value(Args0, St),
    Reply = fun(Answer, StAcc) ->
        send_json(StAcc#st.sock, #{result_key(Name) => maps:put(<<"seq">>, Seq, Answer)}),
        {ok, StAcc, Workers}
    end,
    case Name of
        <<"inspect.getState">> ->
            case maps:get(To, St1#st.mine, none) of
                #proc{kind = actor, module = M, state = State} ->
                    {Value, St2} = encode_value(M:public(State), St1),
                    Reply(#{<<"value">> => Value}, St2);
                #proc{kind = {bare, Pid}} ->
                    case bare_state(Pid) of
                        {ok, State} ->
                            {Value, St2} = encode_value(State, St1),
                            Reply(#{<<"value">> => Value}, St2);
                        none ->
                            Reply(#{<<"value">> => null}, St1)
                    end;
                none ->
                    Reply(#{<<"error">> => <<"no such process">>}, St1)
            end;
        <<"inspect.find">> ->
            case Args of
                [Wanted | _] when is_binary(Wanted) ->
                    case find_process(Wanted, St1) of
                        {ok, {local, FoundId, FoundName}} ->
                            {Value, St2} = encode_value({local, FoundId, FoundName}, St1),
                            Reply(#{<<"value">> => Value}, St2);
                        {ok, FoundPid} when is_pid(FoundPid) ->
                            {Value, St2} = encode_value({hand_out_pid, FoundPid, Wanted}, St1),
                            Reply(#{<<"value">> => Value}, St2);
                        none ->
                            Reply(#{<<"value">> => null}, St1)
                    end;
                _ ->
                    Reply(#{<<"value">> => null}, St1)
            end;
        <<"inspect.exit">> ->
            case maps:get(To, St1#st.mine, none) of
                none ->
                    Reply(#{<<"error">> => <<"no such process">>}, St1);
                _ ->
                    {ok, St2, _W} = Reply(#{<<"value">> => null}, St1),
                    case To of
                        0 -> stop;
                        _ -> stop_proc(To, St2, Workers)
                    end
            end;
        <<"inspect.getTree">> ->
            case maps:get(To, St1#st.mine, none) of
                none ->
                    Reply(#{<<"error">> => <<"no such process">>}, St1);
                Proc ->
                    {Value, St2} = encode_value(tree_node(Proc, Args, St1), St1),
                    Reply(#{<<"value">> => Value}, St2)
            end;
        _ ->
            actor_call(To, Name, Args, Reply, St1)
    end.

actor_call(To, Name, Args, Reply, St1) ->
    case maps:get(To, St1#st.mine, none) of
        #proc{kind = actor, module = M, state = State} = Proc ->
            case erlang:function_exported(M, handle_call, 3) of
                true ->
                    Result = try M:handle_call(Name, Args, State)
                             catch _:_ -> {error, <<"the method failed">>} end,
                    case Result of
                        {reply, Value, NewState} ->
                            Proc2 = Proc#proc{state = NewState},
                            St2 = store(Proc2, St1),
                            {Value2, St3} = encode_value(Value, St2),
                            Reply(#{<<"value">> => Value2}, St3);
                        {noreply, NewState} ->
                            St2 = store(Proc#proc{state = NewState}, St1),
                            Reply(#{<<"error">> => <<"the method did not answer">>}, St2);
                        _ ->
                            Reply(#{<<"error">> => <<"the method answered badly">>}, St1)
                    end;
                false ->
                    Reply(#{<<"error">> => <<"no such method">>}, St1)
            end;
        _ ->
            Reply(#{<<"error">> => <<"no such process">>}, St1)
    end.

%% The tree this connection serves: the root, and every process numbered under
%% it.  A bare pid has no introspection of its own, which is what its status
%% says.
tree_node(Proc, Args, St) ->
    Prefix = case Args of
        [P | _] when is_binary(P) -> P;
        _ -> undefined
    end,
    case Proc#proc.id of
        0 ->
            Children = [tree_child(P, Proc#proc.name, Prefix)
                        || P <- maps:values(St#st.mine), P#proc.id =/= 0],
            #{<<"pname">> => Proc#proc.name,
              <<"parentName">> => null,
              <<"children">> => [C || C <- Children, C =/= drop],
              <<"status">> => <<"running">>};
        _ ->
            #{<<"pname">> => Proc#proc.name,
              <<"parentName">> => (St#st.root)#proc.name,
              <<"children">> => [],
              <<"status">> => status_of(Proc)}
    end.

tree_child(Proc, ParentName, Prefix) ->
    Name = Proc#proc.name,
    case prefix_match(Name, Prefix) of
        true ->
            #{<<"pname">> => Name,
              <<"parentName">> => ParentName,
              <<"children">> => bare_children(Proc),
              <<"status">> => status_of(Proc)};
        false ->
            drop
    end.

%% A supervisor is the one bare process whose children Erlang will name.  A
%% child that is a supervisor is walked too, with a depth cap so a hand-made
%% cycle cannot run forever.
bare_children(#proc{kind = {bare, Pid}, name = ParentName}) ->
    bare_child_nodes(Pid, ParentName, 0);
bare_children(_Proc) ->
    [].

bare_child_nodes(Pid, ParentName, Depth) when Depth < 5 ->
    [#{<<"pname">> => ChildName,
       <<"parentName">> => ParentName,
       <<"children">> => bare_child_nodes(ChildPid, ChildName, Depth + 1),
       <<"status">> => child_status(ChildPid)}
     || {ChildName, ChildPid} <- posipaki_bare:children(Pid)];
bare_child_nodes(_Pid, _ParentName, _Depth) ->
    [].

child_status(Pid) ->
    case posipaki_bare:kind(Pid) of
        plain -> <<"no introspection">>;
        proc_lib -> <<"no introspection">>;
        dead -> <<"no introspection">>;
        _ -> <<"running">>
    end.

prefix_match(_Name, undefined) -> true;
prefix_match(Name, Prefix) when byte_size(Name) >= byte_size(Prefix) ->
    binary:part(Name, 0, byte_size(Prefix)) =:= Prefix;
prefix_match(_Name, _Prefix) -> false.

status_of(#proc{kind = actor}) ->
    <<"running">>;
status_of(#proc{kind = {bare, Pid}}) ->
    case posipaki_bare:kind(Pid) of
        plain -> <<"no introspection">>;
        proc_lib -> <<"no introspection">>;
        dead -> <<"no introspection">>;
        _ -> <<"running">>
    end.

%% A pid is asked through the transparent adapter; a posipaki actor is asked
%% through its callbacks.
bare_state(Pid) ->
    posipaki_bare:state(Pid).

maybe_bare_state(#proc{kind = {bare, Pid}, kinds = Kinds, id = Id}, St, Workers) ->
    case maps:is_key(<<"state">>, Kinds) of
        true ->
            case bare_state(Pid) of
                {ok, State} ->
                    {Value, St2} = encode_value(State, St),
                    send_json(St2#st.sock, #{<<"$state">> => Value, <<"to">> => Id}),
                    {ok, St2, Workers};
                none ->
                    {ok, St, Workers}
            end;
        false ->
            {ok, St, Workers}
    end;
maybe_bare_state(_Proc, St, Workers) ->
    {ok, St, Workers}.

%% Find a process by the name it is known by here: a served process by its
%% name, or a supervisor's child by the id its supervisor holds it under.
find_process(Name, St) ->
    case [P || P <- maps:values(St#st.mine), P#proc.name =:= Name] of
        [Proc | _] ->
            {ok, {local, Proc#proc.id, Proc#proc.name}};
        [] ->
            find_under_supervisors(maps:values(St#st.mine), Name, 0)
    end.

find_under_supervisors([], _Name, _Depth) ->
    none;
find_under_supervisors([#proc{kind = {bare, Pid}} | Rest], Name, Depth) ->
    case find_child(Pid, Name, Depth) of
        {ok, Child} -> {ok, Child};
        none -> find_under_supervisors(Rest, Name, Depth)
    end;
find_under_supervisors([_ | Rest], Name, Depth) ->
    find_under_supervisors(Rest, Name, Depth).

find_child(Pid, Name, Depth) when Depth < 5 ->
    Children = posipaki_bare:children(Pid),
    case [C || {N, C} <- Children, N =:= Name] of
        [Child | _] ->
            {ok, Child};
        [] ->
            lists:foldl(
                fun({_N, Child}, Acc) ->
                    case Acc of
                        none -> find_child(Child, Name, Depth + 1);
                        _ -> Acc
                    end
                end,
                none,
                Children)
    end;
find_child(_Pid, _Name, _Depth) ->
    none.

%% ── values: process references both ways ───────────────────────────────────

decode_value(Value, St) when is_map(Value) ->
    case maps:get(<<"$p">>, Value, undefined) of
        #{<<"id">> := Id, <<"pname">> := Pname} when is_integer(Id) ->
            resolve_ref(Id, Pname, St);
        _ ->
            {Mapped, St2} = maps:fold(
                fun(K, V, {Acc, StAcc}) ->
                    {V2, StNext} = decode_value(V, StAcc),
                    {maps:put(K, V2, Acc), StNext}
                end,
                {#{}, St},
                Value
            ),
            {Mapped, St2}
    end;
decode_value(Value, St) when is_list(Value) ->
    {Out, St2} = lists:foldl(
        fun(V, {Acc, StAcc}) ->
            {V2, StNext} = decode_value(V, StAcc),
            {[V2 | Acc], StNext}
        end,
        {[], St},
        Value
    ),
    {lists:reverse(Out), St2};
decode_value(Value, St) ->
    {Value, St}.

resolve_ref(Id, Pname, St) ->
    case maps:get(Id, St#st.mine, none) of
        none ->
            Far = {far, Id, Pname},
            {Far, St#st{theirs = maps:put(Id, Far, St#st.theirs)}};
        _Proc ->
            {{local, Id, Pname}, St}
    end.

encode_value(Value, St) when is_map(Value) ->
    {Mapped, St2} = maps:fold(
        fun(K, V, {Acc, StAcc}) ->
            {V2, StNext} = encode_value(V, StAcc),
            {maps:put(K, V2, Acc), StNext}
        end,
        {#{}, St},
        Value
    ),
    {Mapped, St2};
encode_value({hand_out_pid, Pid}, St) when is_pid(Pid) ->
    encode_value({hand_out_pid, Pid, <<"pid">>}, St);
encode_value({hand_out_pid, Pid, Name}, St) when is_pid(Pid) ->
    number_pid(Pid, Name, St);
encode_value({hand_out, Name}, St) ->
    case hand_out(Name, St) of
        {undefined, St2} ->
            {null, St2};
        {Id, St2} ->
            {#{<<"$p">> => #{<<"id">> => Id, <<"pname">> => Name}}, St2}
    end;
encode_value({far, Id, Pname}, St) ->
    {#{<<"$p">> => #{<<"id">> => Id, <<"pname">> => Pname}}, St};
encode_value({local, Id, Pname}, St) ->
    {#{<<"$p">> => #{<<"id">> => Id, <<"pname">> => Pname}}, St};
%% A tuple is an array: JSON has no tuple, and this is the mapping an Erlang
%% caller expects when it writes a pair.
encode_value(Value, St) when is_tuple(Value) ->
    encode_value(tuple_to_list(Value), St);
%% A pid is a handle: number it, monitor it, and send the reference.  The
%% connection's own pid is the root, already numbered 0.
encode_value(Pid, St) when is_pid(Pid) ->
    case Pid =:= self() of
        true ->
            Root = St#st.root,
            {#{<<"$p">> => #{<<"id">> => 0, <<"pname">> => Root#proc.name}}, St};
        false ->
            number_pid(Pid, <<"pid">>, St)
    end;
encode_value(Value, St) when is_list(Value) ->
    case Value =/= [] andalso io_lib:printable_unicode_list(Value) of
        true ->
            {unicode:characters_to_binary(Value), St};
        false ->
            encode_list(Value, St)
    end;
encode_value(Value, St) ->
    {Value, St}.

encode_list(Value, St) ->
    {Out, St2} = lists:foldl(
        fun(V, {Acc, StAcc}) ->
            {V2, StNext} = encode_value(V, StAcc),
            {[V2 | Acc], StNext}
        end,
        {[], St},
        Value
    ),
    {lists:reverse(Out), St2}.

%% A pid handed out once keeps its id and its monitor.  The name is the one the
%% first hand-out gave it; a later one does not rename it.
number_pid(Pid, Name, St) ->
    case maps:get(Pid, St#st.pids, undefined) of
        undefined ->
            Id = St#st.next_id,
            _Mon = erlang:monitor(process, Pid),
            Proc = #proc{id = Id, name = Name, kind = {bare, Pid}},
            {#{<<"$p">> => #{<<"id">> => Id, <<"pname">> => Name}}, St#st{
                next_id = Id + 2,
                mine = maps:put(Id, Proc, St#st.mine),
                pids = maps:put(Pid, Id, St#st.pids)
            }};
        Id ->
            Stored = case maps:get(Id, St#st.mine, none) of
                #proc{name = Known} -> Known;
                none -> Name
            end,
            {#{<<"$p">> => #{<<"id">> => Id, <<"pname">> => Stored}}, St}
    end.

send_json(Sock, Frame) ->
    %% A value JSON has no type for — a pid, a ref, a fun — is the actor's
    %% mistake, not the connection's.  The far side is told the wire refused it
    %% and the session goes on; the alternative is one bad value taking down
    %% every process this connection serves.
    try json:encode(Frame) of
        Line ->
            ws_send(Sock, 1, iolist_to_binary(Line))
    catch
        Class:Reason ->
            io:format("posipaki_ws: a frame could not be encoded: ~p:~p~n", [Class, Reason]),
            ws_send(Sock, 1, iolist_to_binary(json:encode(
                #{<<"$error">> => <<"a value in the frame has no JSON form">>})))
    end.
