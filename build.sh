#!/usr/bin/env bash
# Compile the library and copy the application resource where OTP looks for it.
set -euo pipefail
cd "$(dirname "$0")"
mkdir -p ebin
# Behaviours first, so the modules that declare them compile without warnings.
erlc -o ebin src/posipaki_actor.erl src/posipaki_journal.erl
erlc -pa ebin -o ebin src/*.erl
cp src/posipaki_ws.app.src ebin/posipaki_ws.app
