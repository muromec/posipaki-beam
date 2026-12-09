%% The OTP application: a supervisor, and whatever listeners the environment
%% names.  A script that starts listeners by hand does not need it.

-module(posipaki_ws_app).
-behaviour(application).

-export([start/2, stop/1]).

start(_Type, _Args) ->
    posipaki_ws_sup:start_link().

stop(_State) ->
    ok.
