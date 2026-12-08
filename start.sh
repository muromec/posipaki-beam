#!/usr/bin/env bash
# Build and run both services.  Ctrl-C ends them.
set -euo pipefail
cd "$(dirname "$0")"
./build.sh
exec erl -noshell -pa ebin -eval '
    {ok, _J} = posipaki_journal_srv:start_link(demo_journal, #{name => posipaki_journal}),
    {ok, _L1} = posipaki_ws:start_link(#{name => live, port => 8099, actor => demo_counter, workers => [{<<"echo">>, demo_echo}]}),
    {ok, _L2} = posipaki_ws:start_link(#{name => journal, port => 8098, actor => posipaki_journal_actor}),
    receive stop -> ok end.'
