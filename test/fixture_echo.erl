%% A worker the root can hand to the far side: it answers PING with PONG, and
%% its id is one the server numbered.

-module(fixture_echo).
-behaviour(posipaki_actor).

-export([init/1, handle_cast/2, public/1]).

init(_Args) ->
    {ok, #{pings => 0}}.

public(St) ->
    #{<<"pings">> => maps:get(pings, St)}.

handle_cast(#{<<"type">> := <<"PING">>}, St) ->
    Pings = maps:get(pings, St) + 1,
    {noreply, #{pings => Pings}, [#{<<"type">> => <<"PONG">>, <<"from">> => <<"echo">>}]};
handle_cast(_Message, St) ->
    {noreply, St}.
