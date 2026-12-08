%% What a served actor is: the wire's whole demand on the application.
%%
%% The shape is gen_server's, so an Erlang programmer already knows it:
%%
%%   init(Args)                    -> {ok, State}
%%   handle_cast(Message, State)   -> {noreply, State}
%%                                  | {noreply, State, [emission()]}
%%   public(State)                 -> map()
%%   tick(State)                   -> {noreply, State, [emission()]}   (optional)
%%
%% `handle_cast/2` is a message from the far side: no answer goes back, only
%% what the actor emits.  `public/1` is what the far side sees as state.
%% `tick/1`, when exported, runs every two seconds and may emit on its own.

-module(posipaki_actor).

-callback init(Args :: map()) -> {ok, State :: term()}.
-callback handle_cast(Message :: map(), State :: term()) ->
    {noreply, State :: term()} | {noreply, State :: term(), [emission()]}.
-callback public(State :: term()) -> map().
-callback tick(State :: term()) -> {noreply, State :: term(), [emission()]}.

-optional_callbacks([tick/1]).

%% A message to the far side, or one addressed to a process the far side
%% handed this actor.
-type emission() :: map() | {send_to, Ref :: term(), map()}.
