#!/usr/bin/env bash
# Unit tests, then the two wire tests.  Each group gets its own VM so the
# journal starts empty; both VMs are stopped on the way out.
set -euo pipefail
cd "$(dirname "$0")/.."

# Node is the target; bun is only the installer on a machine without npm.
RUNNER="$(command -v node || command -v bun)"
if [ ! -d node_modules ]; then
    if command -v npm >/dev/null 2>&1; then npm install; else bun install; fi
fi

./build.sh
erlc -pa ebin -o ebin posipaki_journal/test/*.erl test/*.erl
erl -noshell -pa ebin -eval 'case eunit:test(posipaki_journal_tests, [verbose]) of ok -> halt(0); _ -> halt(1) end.'

start_server() {
    erl -noshell -pa ebin -eval '
        {ok, _J} = posipaki_journal_srv:start_link(demo_journal, #{name => posipaki_journal}),
        {ok, _L1} = posipaki_ws:start_link(#{name => live, port => 8099, actor => demo_counter}),
        {ok, _L2} = posipaki_ws:start_link(#{name => refs, port => 8097, actor => fixture_actor, workers => [{<<"echo">>, fixture_echo}]}),
        {ok, _L3} = posipaki_ws:start_link(#{name => journal, port => 8098, actor => posipaki_journal_actor}),
        {ok, _L4} = posipaki_ws:start_link(#{name => guarded, port => 8094, actor => demo_counter,
                                             admit => {fixture_admit, allow}}),
        receive stop -> ok end.' >/tmp/posipaki_beam_srv.log 2>&1 &
    SERVER=$!
    trap 'kill "$SERVER" 2>/dev/null || true' EXIT
    for _ in $(seq 1 50); do
        if (exec 3<>/dev/tcp/127.0.0.1/8099) 2>/dev/null; then exec 3>&-; return; fi
        sleep 0.1
    done
    echo "the Erlang server did not start" >&2
    cat /tmp/posipaki_beam_srv.log >&2
    exit 1
}

stop_server() {
    kill "$SERVER" 2>/dev/null || true
    for _ in $(seq 1 50); do
        kill -0 "$SERVER" 2>/dev/null || break
        sleep 0.1
    done
    kill -9 "$SERVER" 2>/dev/null || true
    wait "$SERVER" 2>/dev/null || true
    # The next group binds the same ports; give the kernel a moment to free them.
    for _ in $(seq 1 50); do
        if ! ss -ltn 2>/dev/null | grep -qE ':(8094|8097|8098|8099) '; then return; fi
        sleep 0.1
    done
    echo "ports 8094/8097/8098/8099 did not free" >&2
    return 1
}

start_server
"$RUNNER" test/hardening.mjs
"$RUNNER" test/client.mjs
"$RUNNER" test/refs.mjs
"$RUNNER" test/durable.mjs
stop_server

start_server
"$RUNNER" test/conformance.mjs
stop_server
