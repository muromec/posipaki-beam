%% Children: the journal authority, when the environment names one, then each
%% listener.  The environment is
%%
%%   {journal, #{name => posipaki_journal, spec => demo_journal}},
%%   {listeners, [#{name => live, port => 8099, actor => demo_counter}]}

-module(posipaki_ws_sup).
-behaviour(supervisor).

-export([start_link/0, init/1]).

start_link() ->
    supervisor:start_link({local, ?MODULE}, ?MODULE, []).

init([]) ->
    Journal = journal_child(application:get_env(posipaki_ws, journal, undefined)),
    Listeners = [listener_child(L) || L <- application:get_env(posipaki_ws, listeners, [])],
    {ok, {{one_for_one, 5, 10}, Journal ++ Listeners}}.

journal_child(undefined) ->
    [];
journal_child(#{name := Name, spec := Spec}) ->
    [#{
        id => Name,
        start => {posipaki_journal_srv, start_link, [Spec, #{name => Name}]},
        restart => permanent,
        shutdown => 5000,
        type => worker,
        modules => [posipaki_journal_srv]
    }].

listener_child(Opts) ->
    Name = maps:get(name, Opts),
    #{
        id => Name,
        start => {posipaki_ws, start_link, [Opts]},
        restart => permanent,
        shutdown => 5000,
        type => worker,
        modules => [posipaki_ws]
    }.
