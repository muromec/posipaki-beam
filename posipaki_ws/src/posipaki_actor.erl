%% What a served actor is: the wire's whole demand on the application.
%%
%% The shape is gen_server's, so an Erlang programmer already knows it:
%%
%%   init(Args)                    -> {ok, State}
%%   handle_cast(Message, State)   -> {noreply, State}
%%                                  | {noreply, State, [emission()]}
%%   public(State)                 -> map()
%%   handle_info(Message, State)   -> {noreply, State}                  (optional)
%%                                  | {noreply, State, [emission()]}
%%
%% `handle_cast/2` is a message from the far side: no answer goes back, only
%% what the actor emits.  `public/1` is what the far side sees as state.
%% `tick/1`, when exported, runs every two seconds and may emit on its own.

-module(posipaki_actor).

-callback init(Args :: map()) -> {ok, State :: term()}.
-callback handle_cast(Message :: map(), State :: term()) ->
    {noreply, State :: term()} | {noreply, State :: term(), [emission()]}.
-callback public(State :: term()) -> map().
%% A method the far side may call: the names are announced when the process
%% crosses, and each call is a `$r.call.<name>` frame.
-callback methods() -> [binary()].
-callback handle_call(Method :: binary(), Args :: [term()], State :: term()) ->
    {reply, Value :: term(), State :: term()} | {noreply, State :: term()}.
-callback handle_info(Message :: term(), State :: term()) ->
    {noreply, State :: term()} | {noreply, State :: term(), [emission()]}.

-optional_callbacks([handle_info/2, methods/0, handle_call/3]).

%% A message to the far side, or one addressed to a process the far side
%% handed this actor.
-type emission() :: map() | {send_to, Ref :: term(), map()}.
