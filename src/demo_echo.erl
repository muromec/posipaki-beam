%% A worker the root can hand to the far side: it answers PING with PONG, and
%% its id is one the server numbered.

-module(demo_echo).
-behaviour(posipaki_actor).

-export([init/1, handle/2, public/1]).

init(_Args) ->
    #{pings => 0}.

public(St) ->
    #{<<"pings">> => maps:get(pings, St)}.

handle(#{<<"type">> := <<"PING">>}, St) ->
    Pings = maps:get(pings, St) + 1,
    {#{pings => Pings}, [#{<<"type">> => <<"PONG">>, <<"from">> => <<"echo">>}]};
handle(_Body, St) ->
    {St, []}.
