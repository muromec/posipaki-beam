%% A listener: where posipaki's remote clients connect.
%%
%% Each listener owns one TCP port and one actor module.  Every accepted
%% connection gets a process of its own (posipaki_ws_conn) serving a fresh
%% actor, as a client's `spawn` asks.  The listener is a gen_server so that a
%% supervision tree can own it; `start_link/1` is also the whole API a script
%% needs.
%%
%%   {ok, L} = posipaki_ws:start_link(#{name => live, port => 8099, actor => demo_counter}).

-module(posipaki_ws).
-behaviour(gen_server).

-export([start_link/1, stop/1, port/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2]).

start_link(Opts) ->
    case maps:get(name, Opts, undefined) of
        undefined -> gen_server:start_link(?MODULE, Opts, []);
        Name -> gen_server:start_link({local, Name}, ?MODULE, Opts, [])
    end.

stop(Server) ->
    gen_server:stop(Server).

port(Server) ->
    gen_server:call(Server, port).

init(Opts) ->
    Port = maps:get(port, Opts, 8099),
    Ip = maps:get(ip, Opts, any),
    Actor = maps:get(actor, Opts),
    Workers = maps:get(workers, Opts, []),
    Admit = maps:get(admit, Opts, fun(_Headers) -> ok end),
    {ok, Listen} = gen_tcp:listen(Port, listen_opts(Ip) ++ [
        binary,
        {packet, raw},
        {active, false},
        {reuseaddr, true}
    ]),
    {ok, Actual} = inet:port(Listen),
    Acceptor = spawn_link(fun() -> accept(Listen, Actor, Workers, Admit) end),
    io:format("posipaki_ws: ws://~s:~p (~p)~n", [address(Ip), Actual, Actor]),
    {ok, #{listen => Listen, acceptor => Acceptor, port => Actual}}.

handle_call(port, _From, State) ->
    {reply, maps:get(port, State), State};
handle_call(_Request, _From, State) ->
    {reply, {error, unknown_call}, State}.

handle_cast(_Msg, State) ->
    {noreply, State}.

handle_info(_Info, State) ->
    {noreply, State}.

terminate(_Reason, State) ->
    gen_tcp:close(maps:get(listen, State)),
    ok.

%% `any` is dual-stack: an IPv6 socket that also accepts IPv4, which is what a
%% listener wants unless it is told otherwise.
listen_opts(any) ->
    [inet6, {ip, {0, 0, 0, 0, 0, 0, 0, 0}}, {ipv6_v6only, false}];
listen_opts({_, _, _, _} = Ip) ->
    [inet, {ip, Ip}];
listen_opts({_, _, _, _, _, _, _, _} = Ip) ->
    [inet6, {ip, Ip}].

address(any) -> "[::]";
address(Ip) -> inet:ntoa(Ip).

%% ── the accept loop ────────────────────────────────────────────────────────

accept(Listen, Actor, Workers, Admit) ->
    case gen_tcp:accept(Listen) of
        {ok, Sock} ->
            Pid = spawn(posipaki_ws_conn, starting, [Sock, Actor, Workers, Admit]),
            ok = gen_tcp:controlling_process(Sock, Pid),
            Pid ! go,
            accept(Listen, Actor, Workers, Admit);
        {error, closed} ->
            ok
    end.
