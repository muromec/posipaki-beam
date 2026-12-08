%% What a served actor is: the wire's whole demand on the application.
%%
%% One connection serves one actor, and the actor is a module with these
%% functions.  `init/1` is handed the `$init` body the far side sent; `handle/2`
%% is handed one message body and answers with the state it moved to and the
%% messages it emits.  `public/1` is what the far side sees as `$state`.
%%
%% `tick/1` is optional.  When the module exports it, it is called every
%% TICK_MS and may emit on its own, which is the live half of the seam.

-module(posipaki_actor).

-callback init(Args :: map()) -> State :: term().
-callback handle(Body :: map(), State :: term()) ->
    {State :: term(), [emission()]}.
-callback public(State :: term()) -> map().
-callback tick(State :: term()) -> {State :: term(), [emission()]}.

%% What an actor may put in its list of messages: a message to the far side,
%% or one addressed to a process the far side handed it.
-type emission() :: map() | {send_to, Ref :: term(), map()}.

-optional_callbacks([tick/1]).
