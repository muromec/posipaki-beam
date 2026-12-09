%% A supervisor with one child, used to show that its children are the one
%% tree a bare pid can report.

-module(fixture_sup).
-behaviour(supervisor).

-export([start/0, init/1]).

start() ->
    supervisor:start_link(?MODULE, []).

init([]) ->
    Child = #{
        id => inner,
        start => {fixture_inner_sup, start_link, []},
        restart => permanent,
        shutdown => 5000,
        type => supervisor
    },
    {ok, {{one_for_one, 1, 5}, [Child]}}.
