%% A durable-actor authority, in Erlang.
%%
%% The second prototype: the journal, its filter and its fold live here, and a
%% JS posipaki follower holds no authority at all.  The follower sends
%% ADD_RECORD, hears the answer, and folds the records the journal emits.
%%
%%   {type: "ATTACH"}                          -> the records it already holds
%%   {type: "ADD_RECORD", requestId, request}  -> RECORD, then RECORD_ACCEPTED
%%                                             or RECORD_REJECTED with a reason
%%   {type: "DETACH"}                          -> nothing
%%
%% The record log must outlive a connection, or a second follower arrives at an
%% empty journal.  So the authority is one registered Erlang process, shared by
%% every session; a connection holds only its pid.  This is the same split
%% posipaki's makeDurableActor draws between the authority and the connection
%% that serves it.
%%
%% The rule is the demo's: a request adds a positive number, and the count may
%% not pass 100.

-module(demo_journal).
-export([init/1, public/1, handle/2, tick/1]).

init(_Args) ->
    case whereis(?MODULE) of
        undefined ->
            Pid = spawn(fun() -> loop(#{records => [], count => 0}) end),
            true = register(?MODULE, Pid),
            Pid;
        Pid ->
            Pid
    end.

handle(Body, Pid) ->
    {_State, Messages} = call(Pid, {message, Body}),
    {Pid, Messages}.

public(Pid) ->
    call(Pid, public).

tick(Pid) ->
    {Pid, []}.

call(Pid, Request) ->
    Ref = make_ref(),
    Pid ! {call, self(), Ref, Request},
    receive
        {Ref, Answer} -> Answer
    after 5000 ->
        {error, timeout}
    end.

loop(State) ->
    receive
        {call, From, Ref, {message, Body}} ->
            {State2, Messages} = apply_message(Body, State),
            From ! {Ref, {State2, Messages}},
            loop(State2);
        {call, From, Ref, public} ->
            From ! {Ref, public_state(State)},
            loop(State)
    end.

public_state(State) ->
    #{
        <<"count">> => maps:get(count, State),
        <<"records">> => length(maps:get(records, State))
    }.

apply_message(Body, State) ->
    case maps:get(<<"type">>, Body, undefined) of
        <<"ATTACH">> ->
            Records = maps:get(records, State),
            {State, [#{<<"type">> => <<"RECORD">>, <<"record">> => R} || R <- Records]};
        <<"ADD_RECORD">> ->
            add(Body, State);
        <<"DETACH">> ->
            {State, []};
        _ ->
            {State, []}
    end.

add(Body, State) ->
    RequestId = maps:get(<<"requestId">>, Body, <<>>),
    Request = maps:get(<<"request">>, Body, #{}),
    N = maps:get(<<"n">>, Request, 0),
    Count = maps:get(count, State),
    case is_integer(N) andalso N > 0 andalso Count + N =< 100 of
        true ->
            Record = #{<<"id">> => RequestId, <<"n">> => N},
            State2 = State#{
                records => maps:get(records, State) ++ [Record],
                count => Count + N
            },
            %% The record goes out before the answer, so a follower has folded
            %% it by the time its caller hears that the request was taken.
            {State2, [
                #{<<"type">> => <<"RECORD">>, <<"record">> => Record},
                #{<<"type">> => <<"RECORD_ACCEPTED">>, <<"requestId">> => RequestId}
            ]};
        false ->
            Reason =
                case N > 0 of
                    true -> <<"the journal is full">>;
                    false -> <<"n must be positive">>
                end,
            {State, [
                #{<<"type">> => <<"RECORD_REJECTED">>,
                  <<"requestId">> => RequestId,
                  <<"reason">> => Reason}
            ]}
    end.
