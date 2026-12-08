%% The durable protocol as a posipaki actor: the adapter a listener serves.
%%
%%   {type: "ATTACH"}                          -> the records already in the log
%%   {type: "ADD_RECORD", requestId, request}  -> RECORD, then RECORD_ACCEPTED
%%                                             or RECORD_REJECTED with a reason
%%   {type: "DETACH"}                          -> nothing
%%
%% The authority is a posipaki_journal_srv process.  Its name comes from the
%% `$init` argument `journal`, or from the application environment, and defaults
%% to `posipaki_journal`.

-module(posipaki_journal_actor).
-behaviour(posipaki_actor).

-export([init/1, handle_cast/2, public/1, tick/1]).

init(Args) ->
    Default = application:get_env(posipaki_ws, journal, posipaki_journal),
    {ok, maps:get(<<"journal">>, Args, Default)}.

handle_cast(#{<<"type">> := <<"ATTACH">>}, Name) ->
    Records = posipaki_journal_srv:records(Name),
    {noreply, Name, [record_message(R) || R <- Records]};
handle_cast(#{<<"type">> := <<"ADD_RECORD">>, <<"requestId">> := RequestId,
         <<"request">> := Request}, Name) ->
    case posipaki_journal_srv:append(Name, RequestId, Request) of
        {ok, Record} ->
            %% The record goes out before the answer, so a follower has folded
            %% it by the time its caller hears that the request was taken.
            {noreply, Name, [
                record_message(Record),
                #{<<"type">> => <<"RECORD_ACCEPTED">>, <<"requestId">> => RequestId}
            ]};
        {refused, Reason} ->
            {noreply, Name, [
                #{<<"type">> => <<"RECORD_REJECTED">>,
                  <<"requestId">> => RequestId,
                  <<"reason">> => Reason}
            ]}
    end;
handle_cast(#{<<"type">> := <<"DETACH">>}, Name) ->
    {noreply, Name};
handle_cast(_Body, Name) ->
    {noreply, Name}.

public(Name) ->
    posipaki_journal_srv:public(Name).

tick(Name) ->
    {noreply, Name, []}.

record_message(Record) ->
    #{<<"type">> => <<"RECORD">>, <<"record">> => Record}.
