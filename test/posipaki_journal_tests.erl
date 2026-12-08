%% The laws of a durable authority, as the Erlang side applies them.

-module(posipaki_journal_tests).
-include_lib("eunit/include/eunit.hrl").

start() ->
    {ok, J} = posipaki_journal_srv:start_link(demo_journal),
    J.

append(J, Id, N) ->
    posipaki_journal_srv:append(J, Id, #{<<"n">> => N}).

%% An empty log is an ordinary state: the first request is judged against
%% nothing rather than refused for want of a fold.
empty_log_takes_first_request_test() ->
    J = start(),
    ?assertEqual(null, posipaki_journal_srv:fold(J)),
    ?assertMatch({ok, #{<<"n">> := 5}}, append(J, <<"r1">>, 5)),
    ?assertEqual(#{count => 5}, posipaki_journal_srv:fold(J)),
    gen_server:stop(J).

%% A refused request writes nothing and moves nothing.
refusal_writes_nothing_test() ->
    J = start(),
    ?assertEqual({refused, <<"n must be positive">>}, append(J, <<"r1">>, -2)),
    ?assertEqual([], posipaki_journal_srv:records(J)),
    ?assertEqual(null, posipaki_journal_srv:fold(J)),
    ?assertEqual({refused, <<"n must be positive">>}, append(J, <<"r2">>, 0)),
    gen_server:stop(J).

%% The filter sees the fold as it stands, so a full journal refuses.
full_journal_refuses_test() ->
    J = start(),
    {ok, _} = append(J, <<"r1">>, 5),
    ?assertEqual({refused, <<"the journal is full">>}, append(J, <<"r2">>, 98)),
    ?assertEqual(1, length(posipaki_journal_srv:records(J))),
    gen_server:stop(J).

%% The fold is reduce over the records the log accepted, and nothing else.
fold_is_reduce_over_accepted_test() ->
    J = start(),
    Requests = [5, -2, 40, 0, 60],
    lists:foreach(
        fun({I, N}) -> append(J, integer_to_binary(I), N) end,
        lists:zip(lists:seq(1, length(Requests)), Requests)
    ),
    Records = posipaki_journal_srv:records(J),
    Expected = lists:foldl(
        fun(#{<<"n">> := N}, Acc) -> Acc#{count => maps:get(count, Acc) + N} end,
        #{count => 0},
        Records
    ),
    ?assertEqual(Expected, posipaki_journal_srv:fold(J)),
    ?assertEqual([#{<<"n">> => 5}, #{<<"n">> => 40}], Records),
    ?assertEqual(#{<<"count">> => 45, <<"records">> => 2}, posipaki_journal_srv:public(J)),
    gen_server:stop(J).
