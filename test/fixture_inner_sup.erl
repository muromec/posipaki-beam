%% The inner supervisor: its child is the gen_server the tree test looks for.

-module(fixture_inner_sup).
-behaviour(supervisor).

-export([start_link/0, init/1]).

start_link() ->
    supervisor:start_link(?MODULE, []).

init([]) ->
    Child = #{
        id => worker,
        start => {fixture_gen_server, start_link, []},
        restart => permanent,
        shutdown => 5000,
        type => worker
    },
    {ok, {{one_for_one, 1, 5}, [Child]}}.
