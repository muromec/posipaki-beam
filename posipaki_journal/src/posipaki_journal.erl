%% What a durable authority is, in Erlang: the same four words the JS spec uses.
%%
%%   filter(State, Request)  -> pass | {refuse, Reason}
%%   map(State, Request)     -> Record
%%   reduce(State, Record)   -> State
%%   public(State)           -> map()
%%
%% `State` is `null` until the first record, so an empty log is an ordinary
%% case rather than one the spec has to special-case.  The server applies the
%% four: a request the filter refuses writes nothing; one it passes is mapped
%% exactly once, reduced into the fold, and appended to the log.

-module(posipaki_journal).

-callback filter(State :: term() | null, Request :: map()) ->
    pass | {refuse, Reason :: term()}.
-callback map(State :: term() | null, Request :: map()) -> Record :: map().
-callback reduce(State :: term() | null, Record :: map()) -> State :: term().
-callback public(State :: term() | null) -> map().
