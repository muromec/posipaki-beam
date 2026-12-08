%% A small live counter: the example actor, and the whole of the application
%% side of the wire.
%%
%%   {type: "PING"}    -> {type: "PONG", count}
%%   {type: "ADD", n}  -> {type: "COUNT", count}   (n must be an integer)
%%   {type: "RESET"}   -> {type: "COUNT", count}
%% and a TICK every two seconds while the client asked for messages.

-module(demo_counter).
-behaviour(posipaki_actor).

-export([init/1, public/1, handle_cast/2, handle_call/3, handle_info/2, methods/0]).

init(Args) ->
    schedule_tick(),
    {ok, #{count => maps:get(<<"start">>, Args, 0), pings => 0}}.

public(#{count := Count, pings := Pings}) ->
    #{<<"count">> => Count, <<"pings">> => Pings}.

handle_cast(#{<<"type">> := <<"PING">>}, State) ->
    State2 = State#{pings => maps:get(pings, State) + 1},
    {noreply, State2, [
        #{<<"type">> => <<"PONG">>, <<"count">> => maps:get(count, State2)}
    ]};
handle_cast(#{<<"type">> := <<"ADD">>, <<"n">> := N}, State) when is_integer(N) ->
    State2 = State#{count => maps:get(count, State) + N},
    {noreply, State2, [
        #{<<"type">> => <<"COUNT">>, <<"count">> => maps:get(count, State2)}
    ]};
handle_cast(#{<<"type">> := <<"RESET">>}, State) ->
    {noreply, State#{count => 0}, [
        #{<<"type">> => <<"COUNT">>, <<"count">> => 0}
    ]};
handle_cast(_Message, State) ->
    {noreply, State}.

methods() ->
    [<<"get">>].

handle_call(<<"get">>, [], State) ->
    {reply, #{<<"count">> => maps:get(count, State)}, State};
handle_call(_Method, _Args, State) ->
    {reply, {error, unknown_method}, State}.

handle_info(tick, State) ->
    schedule_tick(),
    {noreply, State, [
        #{<<"type">> => <<"TICK">>, <<"count">> => maps:get(count, State)}
    ]}.

schedule_tick() ->
    erlang:send_after(2000, self(), {posipaki_info, tick}).
