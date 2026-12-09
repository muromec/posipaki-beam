%% One handle, two kinds of process, the same three verbs.
%%
%% A local handle names an actor this connection serves; a far handle names a
%% process of the far side's that it handed us.  `send/2`, `state/1` and
%% `subscribe/2` are answered for both, so an Erlang process does not have to
%% know which kind it was given.
%%
%% Events go to the subscriber as
%%   {posipaki_event, Key, {message, Body} | {state, State} | {exit, Code}}
%% and the key is what `key/1` would give for the handle.
%%
%% `state/1` is immediate for a local actor; for a far process the connection
%% asks the far side for a snapshot and waits for it, because that is the only
%% way it can be known.

-module(posipaki_handle).

-export([local/2, far/2, send/2, state/1, subscribe/2, unsubscribe/2, stop/1, id/1, name/1, key/1]).

-define(TIMEOUT, 2000).

local(Connection, Name) when is_pid(Connection) ->
    case call(Connection, {lookup, Name}) of
        {ok, Id, Pname} -> {local, Connection, Id, Pname};
        {error, _} = Error -> Error
    end.

far(Connection, {far, _Id, _Pname} = Ref) when is_pid(Connection) ->
    {far, Connection, Ref};
far(_Connection, Other) ->
    {error, {not_a_remote_process, Other}}.

send({local, Connection, Id, _Pname}, Body) when is_map(Body) ->
    Connection ! {posipaki_send_local, Id, Body},
    ok;
send({far, Connection, {far, Id, Pname}}, Body) when is_map(Body) ->
    Connection ! {posipaki_send, {far, Id, Pname}, Body},
    ok;
send(Handle, _Body) ->
    {error, {not_a_handle, Handle}}.

state({local, Connection, Id, _Pname}) ->
    call(Connection, {state_local, Id});
state({far, Connection, {far, Id, _Pname}}) ->
    call(Connection, {state_far, Id}).

subscribe(Handle, Pid) when is_pid(Pid) ->
    case key(Handle) of
        {ok, Key, Connection} ->
            Connection ! {posipaki_subscribe, Key, Pid},
            ok;
        Error ->
            Error
    end.

unsubscribe(Handle, Pid) when is_pid(Pid) ->
    case key(Handle) of
        {ok, Key, Connection} ->
            Connection ! {posipaki_unsubscribe, Key, Pid},
            ok;
        Error ->
            Error
    end.

stop({local, Connection, Id, _Pname}) ->
    Connection ! {posipaki_stop_local, Id},
    ok;
stop({far, Connection, {far, Id, Pname}}) ->
    Connection ! {posipaki_stop_far, Id, Pname},
    ok;
stop(Handle) ->
    {error, {not_a_handle, Handle}}.

id({local, _Connection, Id, _Pname}) -> Id;
id({far, _Connection, {far, Id, _Pname}}) -> Id;
id(Other) -> {error, {not_a_handle, Other}}.

name({local, _Connection, _Id, Pname}) -> Pname;
name({far, _Connection, {far, _Id, Pname}}) -> Pname;
name(Other) -> {error, {not_a_handle, Other}}.

key({local, Connection, Id, _Pname}) -> {ok, {local, Id}, Connection};
key({far, Connection, {far, Id, _Pname}}) -> {ok, {far, Id}, Connection};
key(Other) -> {error, {not_a_handle, Other}}.

call(Connection, Request) ->
    Ref = make_ref(),
    Connection ! {posipaki_call, self(), Ref, Request},
    receive
        {Ref, Answer} -> Answer
    after ?TIMEOUT ->
        {error, timeout}
    end.
