%% A process the far side handed us, and the one thing it can be used for.
%%
%% It arrives as `{far, Id, Pname}`: a per-connection id, a name for display,
%% and nothing else.  Sending to it is the whole surface — `send/3` hands the
%% connection the message, and the connection writes the `$msg` frame.  Any
%% Erlang process holding the connection's pid can call this, so a timer or a
%% worker can answer a client without being the actor that received it.
%%
%% What it cannot do is as important: no call, no state, no monitor, no link,
%% and no way to hear that the process behind it ended.  The id belongs to one
%% connection, so a reference kept past it, or used on another one, is a number
%% that names nothing.

-module(posipaki_ref).
-export([send/3, id/1, name/1]).

send(Connection, {far, _Id, _Pname} = Ref, Body) when is_pid(Connection), is_map(Body) ->
    Connection ! {posipaki_send, Ref, Body},
    ok;
send(_Connection, Ref, _Body) ->
    {error, {not_a_remote_process, Ref}}.

id({far, Id, _Pname}) -> Id;
id(Other) -> {error, {not_a_remote_process, Other}}.

name({far, _Id, Pname}) -> Pname;
name(Other) -> {error, {not_a_remote_process, Other}}.
