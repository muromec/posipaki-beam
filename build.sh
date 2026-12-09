#!/usr/bin/env bash
# Compile both packages and the examples into one ebin/ for the dev tests and
# the scripts.  Each package also builds on its own with rebar3.
set -euo pipefail
cd "$(dirname "$0")"
rm -rf ebin
mkdir -p ebin
# Behaviours first, so the modules that declare them compile without warnings.
erlc -o ebin posipaki_ws/src/posipaki_actor.erl posipaki_journal/src/posipaki_journal.erl
erlc -pa ebin -o ebin posipaki_ws/src/*.erl posipaki_journal/src/*.erl examples/*.erl
cp posipaki_ws/src/posipaki_ws.app.src ebin/posipaki_ws.app
cp posipaki_journal/src/posipaki_journal.app.src ebin/posipaki_journal.app
