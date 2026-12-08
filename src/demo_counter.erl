%% The actor posipaki_ws serves in the first prototype: a small live counter.
%%
%% It answers two messages and says one thing on its own, which is the point:
%% the tick is a push the far side never asked for, beyond the first tune.
%%
%%   {type: "PING"}            -> {type: "PONG", count}
%%   {type: "ADD", n}          -> {type: "COUNT", count}
%% and every TICK_MS while the far side asked for messages:
%%                              {type: "TICK", count}

-module(demo_counter).
-behaviour(posipaki_actor).
-export([init/1, public/1, handle/2, tick/1]).

init(Args) ->
    Start = maps:get(<<"start">>, Args, 0),
    #{
        count => Start,
        pings => 0,
        label => maps:get(<<"label">>, Args, <<"live">>),
        bare => spawn(fun bare_loop/0)
    }.

public(St) ->
    #{
        <<"count">> => maps:get(count, St),
        <<"pings">> => maps:get(pings, St),
        <<"label">> => maps:get(label, St)
    }.

handle(Body, St) ->
    case maps:get(<<"type">>, Body, undefined) of
        <<"PING">> ->
            Pings = maps:get(pings, St) + 1,
            St2 = St#{pings => Pings},
            {St2, [#{<<"type">> => <<"PONG">>, <<"count">> => maps:get(count, St2)}]};
        <<"ADD">> ->
            N = maps:get(<<"n">>, Body, 1),
            St2 = St#{count => maps:get(count, St) + N},
            {St2, [#{<<"type">> => <<"COUNT">>, <<"count">> => maps:get(count, St2)}]};
        <<"WORKER">> ->
            %% The connection turns this marker into a process reference to the
            %% worker the listener configured under that name.
            {St, [#{<<"type">> => <<"WORKER">>, <<"worker">> => {hand_out, <<"echo">>}}]};
        <<"HERE">> ->
            %% The body carries a process the far side handed us; send it a
            %% message addressed to that process.
            case maps:get(<<"helper">>, Body, undefined) of
                {far, Id, _Pname} = Helper ->
                    {St#{helper => Helper}, [
                        #{<<"type">> => <<"HAS_HELPER">>, <<"id">> => Id},
                        {send_to, Helper, #{<<"type">> => <<"HELLO">>}}
                    ]};
                _ ->
                    {St, [#{<<"type">> => <<"NO_HELPER">>}]}
            end;
        <<"UNIFORM">> ->
            %% One probe, two kinds of handle, the same verbs.  It reports to
            %% the far process it was given.
            case maps:get(<<"helper">>, Body, undefined) of
                {far, _Id, _Pname} = Helper ->
                    Connection = self(),
                    spawn(fun() -> uniform_probe(Connection, Helper) end),
                    {St, []};
                _ ->
                    {St, [#{<<"type">> => <<"NO_HELPER">>}]}
            end;
        <<"TERM">> ->
            %% Idiomatic Erlang, no markers: a tuple of a string and a pid.
            %% The adapter turns it into an array and a process reference.
            {St, [#{<<"type">> => <<"TERM">>,
                    <<"pair">> => {<<"hi">>, self()}}]};
        <<"BARE">> ->
            %% A plain Erlang process: no state, no methods, only an address.
            {St, [#{<<"type">> => <<"BARE">>,
                    <<"pid">> => {hand_out_pid, maps:get(bare, St), <<"bare">>}}]};
        <<"TELL">> ->
            %% A process that is not this actor sends to the reference: it has
            %% the connection's pid, which is what self() is inside a handler.
            case maps:get(helper, St, undefined) of
                {far, _Id, _Pname} = Helper ->
                    Connection = self(),
                    spawn(fun() ->
                        timer:sleep(50),
                        posipaki_ref:send(Connection, Helper, #{<<"type">> => <<"LATE">>})
                    end),
                    {St, []};
                _ ->
                    {St, [#{<<"type">> => <<"NO_HELPER">>}]}
            end;
        _ ->
            {St, [#{<<"type">> => <<"UNKNOWN">>}]}
    end.

tick(St) ->
    {St, [#{<<"type">> => <<"TICK">>, <<"count">> => maps:get(count, St)}]}.


%% A plain process: it knows one message shape and answers the reference the
%% body carried.  It has no state to publish and no methods to answer.
bare_loop() ->
    receive
        {posipaki, Connection, _From, #{<<"type">> := <<"PING">>, <<"reply">> := Reply}} ->
            posipaki_ref:send(Connection, Reply, #{<<"type">> => <<"PONG">>, <<"from">> => <<"bare">>}),
            bare_loop();
        {posipaki, _Connection, _From, #{<<"type">> := <<"DIE">>}} ->
            ok;
        _Other ->
            bare_loop()
    end.


%% ── the same verbs for a local actor and a posipaki ref ─────────────────────

uniform_probe(Connection, HelperRef) ->
    Local = posipaki_handle:local(Connection, <<"echo">>),
    Far = posipaki_handle:far(Connection, HelperRef),
    ok = posipaki_handle:subscribe(Local, self()),
    ok = posipaki_handle:subscribe(Far, self()),
    ok = posipaki_handle:send(Local, #{<<"type">> => <<"PING">>}),
    ok = posipaki_handle:send(Far, #{<<"type">> => <<"HELLO">>}),
    collect(Connection, Local, Far, #{local => false, far => false}).

collect(Connection, Local, Far, #{local := true, far := true} = Seen) ->
    report(Connection, Local, Far, Seen);
collect(Connection, Local, Far, Seen) ->
    receive
        {posipaki_event, {local, _}, {message, #{<<"type">> := <<"PONG">>}}} ->
            collect(Connection, Local, Far, Seen#{local => true});
        {posipaki_event, {far, _}, {message, #{<<"type">> := <<"ACK">>}}} ->
            collect(Connection, Local, Far, Seen#{far => true});
        {posipaki_event, _Key, _Event} ->
            collect(Connection, Local, Far, Seen)
    after 2000 ->
        report(Connection, Local, Far, Seen)
    end.

report(_Connection, Local, Far, Seen) ->
    LocalState = posipaki_handle:state(Local),
    FarState = posipaki_handle:state(Far),
    posipaki_handle:send(Far, #{
        <<"type">> => <<"REPORT">>,
        <<"local">> => maps:get(local, Seen),
        <<"far">> => maps:get(far, Seen),
        <<"local_state">> => LocalState,
        <<"far_state">> => FarState
    }).
