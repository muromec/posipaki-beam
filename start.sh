#!/usr/bin/env bash
# Build and run the Erlang side.  Ctrl-C ends it.
set -euo pipefail
cd "$(dirname "$0")"
erlc -o src src/*.erl
exec erl -noshell -pa src -eval 'posipaki_ws:start(), receive stop -> ok end.'
