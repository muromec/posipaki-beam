%% The spec the demo journal runs: a request adds a positive number, and the
%% count may not pass 100.  The authority process, the log and the durable
%% protocol live in posipaki_journal_srv and posipaki_journal_actor; this file
%% is only the rule.

-module(demo_journal).
-behaviour(posipaki_journal).

-export([filter/2, map/2, reduce/2, public/1]).

filter(null, Request) ->
    check(0, Request);
filter(#{count := Count}, Request) ->
    check(Count, Request);
filter(_State, _Request) ->
    {refuse, <<"the request has no n">>}.

check(Count, #{<<"n">> := N}) when is_integer(N), N > 0, Count + N =< 100 ->
    pass;
check(Count, #{<<"n">> := N}) when is_integer(N), N > 0 ->
    _ = Count,
    {refuse, <<"the journal is full">>};
check(_Count, _Request) ->
    {refuse, <<"n must be positive">>}.

map(_State, #{<<"n">> := N}) ->
    #{<<"n">> => N}.

reduce(null, #{<<"n">> := N}) ->
    #{count => N};
reduce(#{count := Count}, #{<<"n">> := N}) ->
    #{count => Count + N}.

public(null) ->
    #{<<"count">> => 0};
public(#{count := Count}) ->
    #{<<"count">> => Count}.
