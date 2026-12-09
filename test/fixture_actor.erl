%% The actor the wire tests drive: it hands out a worker and a bare pid, keeps
%% a reference the far side gave it, and runs the uniform-handle probe.  None
%% of this belongs in an example.

-module(fixture_actor).
-behaviour(posipaki_actor).

-export([init/1, public/1, handle_cast/2]).

init(_Args) ->
    {ok, Gs} = fixture_gen_server:start(),
    {ok, Sup} = fixture_sup:start(),
    unlink(Sup),   %% the fixture must not die with the supervisor it hands out
    {ok, #{bare => spawn(fun bare_loop/0), gs => Gs, sup => Sup, helper => undefined}}.

public(_State) ->
    #{}.

handle_cast(#{<<"type">> := <<"WORKER">>}, State) ->
    {noreply, State, [
        #{<<"type">> => <<"WORKER">>, <<"worker">> => {hand_out, <<"echo">>}}
    ]};
handle_cast(#{<<"type">> := <<"GEN_SERVER">>}, State) ->
    {noreply, State, [
        #{<<"type">> => <<"GEN_SERVER">>,
          <<"pid">> => {hand_out_pid, maps:get(gs, State), <<"gs">>}}
    ]};
handle_cast(#{<<"type">> := <<"SUPERVISOR">>}, State) ->
    {noreply, State, [
        #{<<"type">> => <<"SUPERVISOR">>,
          <<"pid">> => {hand_out_pid, maps:get(sup, State), <<"sup">>}}
    ]};
handle_cast(#{<<"type">> := <<"BARE">>}, State) ->
    {noreply, State, [
        #{<<"type">> => <<"BARE">>, <<"pid">> => {hand_out_pid, maps:get(bare, State), <<"bare">>}}
    ]};
handle_cast(#{<<"type">> := <<"TERM">>}, State) ->
    {noreply, State, [
        #{<<"type">> => <<"TERM">>, <<"pair">> => {<<"hi">>, self()}}
    ]};
handle_cast(#{<<"type">> := <<"HERE">>} = Message, State) ->
    case maps:get(<<"helper">>, Message, undefined) of
        {far, Id, _Pname} = Helper ->
            {noreply, State#{helper => Helper}, [
                #{<<"type">> => <<"HAS_HELPER">>, <<"id">> => Id},
                {send_to, Helper, #{<<"type">> => <<"HELLO">>}}
            ]};
        _ ->
            {noreply, State, [#{<<"type">> => <<"NO_HELPER">>}]}
    end;
handle_cast(#{<<"type">> := <<"TELL">>}, State) ->
    case maps:get(helper, State, undefined) of
        {far, _Id, _Pname} = Helper ->
            Connection = self(),
            spawn(fun() ->
                timer:sleep(50),
                posipaki_ref:send(Connection, Helper, #{<<"type">> => <<"LATE">>})
            end),
            {noreply, State};
        _ ->
            {noreply, State, [#{<<"type">> => <<"NO_HELPER">>}]}
    end;
handle_cast(#{<<"type">> := <<"UNIFORM">>} = Message, State) ->
    case maps:get(<<"helper">>, Message, undefined) of
        {far, _Id, _Pname} = Helper ->
            Connection = self(),
            spawn(fun() -> uniform_probe(Connection, Helper) end),
            {noreply, State};
        _ ->
            {noreply, State, [#{<<"type">> => <<"NO_HELPER">>}]}
    end;
handle_cast(_Message, State) ->
    {noreply, State}.

%% ── a plain process the root hands out ─────────────────────────────────────

bare_loop() ->
    receive
        {posipaki, Connection, _From, #{<<"type">> := <<"PING">>, <<"reply">> := Reply}} ->
            posipaki_ref:send(Connection, Reply,
                              #{<<"type">> => <<"PONG">>, <<"from">> => <<"bare">>}),
            bare_loop();
        {posipaki, _Connection, _From, #{<<"type">> := <<"DIE">>}} ->
            ok;
        _Other ->
            bare_loop()
    end.

%% ── the same verbs for a local actor and a posipaki ref ────────────────────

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
