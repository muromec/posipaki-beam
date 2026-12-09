%% What a pid that is not a posipaki actor can be asked, and how each answer is
%% found in Erlang's own terms.
%%
%% A plain spawn has only a mailbox: send and death.  A proc_lib process — a
%% gen_server, a gen_statem, a supervisor — says more through `sys`: its state,
%% and for a supervisor its children.  The behaviour's callbacks declare a
%% posipaki actor explicitly; this module is the transparent adapter for
%% everything else, mapping each concept to the level the process actually
%% offers.

-module(posipaki_bare).

-export([kind/1, state/1, send/4, stop/1, suspend/1, resume/1, children/1, name/1]).

%% plain | gen_server | gen_statem | gen_event | supervisor | proc_lib | dead
kind(Pid) when is_pid(Pid) ->
    case process_info(Pid, dictionary) of
        {dictionary, Dictionary} ->
            case lists:keyfind('$initial_call', 1, Dictionary) of
                {'$initial_call', {supervisor, _, _}} ->
                    supervisor;
                {'$initial_call', {gen_event, _, _}} ->
                    gen_event;
                {'$initial_call', {_, _, _}} ->
                    status_module(sys_status_module(Pid));
                false ->
                    plain
            end;
        undefined ->
            dead
    end.

status_module(gen_server) -> gen_server;
status_module(gen_statem) -> gen_statem;
status_module(gen_event) -> gen_event;
status_module(_) -> proc_lib.

sys_status_module(Pid) ->
    try sys:get_status(Pid, 100) of
        {status, _Pid, {module, Mod}, _Data} -> Mod;
        _Other -> other
    catch
        _:_ -> other
    end.

state(Pid) ->
    case kind(Pid) of
        plain -> none;
        proc_lib -> none;
        dead -> none;
        _ -> try {ok, sys:get_state(Pid, 100)} catch _:_ -> none end
    end.

%% A posipaki message becomes what that kind of process listens for: a cast for
%% the gen_* behaviours, the envelope for a plain pid, which is the only way it
%% can learn where a reply goes.
send(Pid, Connection, From, Body) ->
    case kind(Pid) of
        gen_server -> gen_server:cast(Pid, Body);
        gen_statem -> gen_statem:cast(Pid, Body);
        _ -> Pid ! {posipaki, Connection, From, Body}
    end.

stop(Pid) ->
    case kind(Pid) of
        gen_server -> try gen_server:stop(Pid, shutdown, 5000) catch _:_ -> ok end;
        gen_statem -> try gen_statem:stop(Pid, shutdown, 5000) catch _:_ -> ok end;
        _ -> exit(Pid, shutdown)
    end.

suspend(Pid) ->
    case kind(Pid) of
        plain -> ok;
        proc_lib -> ok;
        dead -> ok;
        _ -> try sys:suspend(Pid) catch _:_ -> ok end
    end.

resume(Pid) ->
    case kind(Pid) of
        plain -> ok;
        proc_lib -> ok;
        dead -> ok;
        _ -> try sys:resume(Pid) catch _:_ -> ok end
    end.

%% A supervisor's children, by the id it holds them under.  Nothing else has a
%% child list Erlang will hand over.
children(Pid) ->
    case kind(Pid) of
        supervisor ->
            try supervisor:which_children(Pid) of
                ChildSpecs ->
                    [{name_of(Id), Child} || {Id, Child, _Type, _Modules} <- ChildSpecs,
                                              is_pid(Child)]
            catch
                _:_ -> []
            end;
        _ ->
            []
    end.

name(Pid) ->
    case process_info(Pid, registered_name) of
        {registered_name, Registered} when is_atom(Registered) -> atom_to_binary(Registered);
        _ -> <<"pid">>
    end.

name_of(Id) when is_atom(Id) -> atom_to_binary(Id);
name_of(Id) when is_binary(Id) -> Id;
name_of(Id) -> iolist_to_binary(io_lib:format("~p", [Id])).
