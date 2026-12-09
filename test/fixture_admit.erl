-module(fixture_admit).
-export([allow/1]).

allow(#{<<"x-token">> := <<"secret">>}) -> ok;
allow(_Headers) -> {deny, <<"no token">>}.
