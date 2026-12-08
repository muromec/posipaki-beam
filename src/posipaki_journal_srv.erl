%% One durable authority: a log, a fold, and the four words of a spec.
%%
%% A registered process, shared by every connection.  A connection holds its
%% name (or pid); the log outlives it, which is what makes a second follower
%% see the history rather than an empty journal.
%%
%%   {ok, J} = posipaki_journal_srv:start_link(demo_journal, #{name => posipaki_journal}).

-module(posipaki_journal_srv).
-behaviour(gen_server).

-export([start_link/1, start_link/2, append/3, records/1, fold/1, public/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2]).

start_link(Spec) ->
    start_link(Spec, #{}).

start_link(Spec, Opts) ->
    case maps:get(name, Opts, undefined) of
        undefined -> gen_server:start_link(?MODULE, {Spec, Opts}, []);
        Name -> gen_server:start_link({local, Name}, ?MODULE, {Spec, Opts}, [])
    end.

append(Server, RequestId, Request) ->
    gen_server:call(Server, {append, RequestId, Request}, 5000).

records(Server) ->
    gen_server:call(Server, records, 5000).

fold(Server) ->
    gen_server:call(Server, fold, 5000).

public(Server) ->
    gen_server:call(Server, public, 5000).

init({Spec, _Opts}) ->
    {ok, #{spec => Spec, fold => null, records => []}}.

handle_call({append, _RequestId, Request}, _From, State) ->
    Spec = maps:get(spec, State),
    Fold = maps:get(fold, State),
    case Spec:filter(Fold, Request) of
        pass ->
            %% filter gates map: a pass means map is called exactly once.
            Record = Spec:map(Fold, Request),
            Fold2 = Spec:reduce(Fold, Record),
            Records = maps:get(records, State) ++ [Record],
            {reply, {ok, Record}, State#{fold => Fold2, records => Records}};
        {refuse, Reason} ->
            {reply, {refused, Reason}, State}
    end;
handle_call(records, _From, State) ->
    {reply, maps:get(records, State), State};
handle_call(fold, _From, State) ->
    {reply, maps:get(fold, State), State};
handle_call(public, _From, State) ->
    Spec = maps:get(spec, State),
    Public = maps:put(<<"records">>, length(maps:get(records, State)), Spec:public(maps:get(fold, State))),
    {reply, Public, State};
handle_call(_Request, _From, State) ->
    {reply, {error, unknown_call}, State}.

handle_cast(_Msg, State) ->
    {noreply, State}.

handle_info(_Info, State) ->
    {noreply, State}.

terminate(_Reason, _State) ->
    ok.
