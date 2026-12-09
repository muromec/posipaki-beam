#!/usr/bin/env bash
# Build, test and optionally publish the packages.
#
#   ./release.sh              dry run: test, build what can be built, publish nothing
#   ./release.sh --publish    publish posipaki_ws, then the packages that depend on it
#   ./release.sh --skip-tests build and publish without the test gate
#
# posipaki_ws goes first.  posipaki_journal and posipaki_ws_cowboy name it as
# "~> <ws minor>" and are built only after that release is on Hex; a dry run
# builds what is publishable today and says what waits for the core.
set -euo pipefail
cd "$(dirname "$0")"

REBAR3="${REBAR3:-rebar3}"
PUBLISH=0
TESTS=1
for arg in "$@"; do
    case "$arg" in
        --publish) PUBLISH=1 ;;
        --dry-run) PUBLISH=0 ;;
        --skip-tests) TESTS=0 ;;
        -h|--help) sed -n '2,12p' "$0"; exit 0 ;;
        *) echo "release: unknown argument: $arg" >&2; exit 2 ;;
    esac
done

refuse() { echo "release: $*" >&2; exit 1; }

command -v "$REBAR3" >/dev/null 2>&1 || refuse "rebar3 is not on PATH (set REBAR3=/path/to/rebar3)"
[ -z "$(git status --porcelain)" ] || refuse "the tree has changes: commit or stash them first"
[ "$(git rev-parse --abbrev-ref HEAD)" = "master" ] || refuse "release from master, not $(git rev-parse --abbrev-ref HEAD)"
git fetch --quiet origin master
[ "$(git rev-parse HEAD)" = "$(git rev-parse origin/master)" ] || refuse "HEAD is not origin/master; push first"

version_of() {
    sed -n 's/.*{vsn, "\([^"]*\)"}.*/\1/p' "$1" | head -1
}
dep_of() {
    sed -n 's/.*{posipaki_ws, "\([^"]*\)"}.*/\1/p' "$1" | head -1
}

WS_VERSION="$(version_of posipaki_ws/src/posipaki_ws.app.src)"
JOURNAL_VERSION="$(version_of posipaki_journal/src/posipaki_journal.app.src)"
COWBOY_VERSION="$(version_of posipaki_ws_cowboy/src/posipaki_ws_cowboy.app.src)"
[ -n "$WS_VERSION" ] || refuse "cannot read the posipaki_ws version"

WS_MINOR="${WS_VERSION%.*}"
for pair in "posipaki_journal:$JOURNAL_VERSION" "posipaki_ws_cowboy:$COWBOY_VERSION"; do
    pkg="${pair%%:*}"
    dep="$(dep_of "$pkg/rebar.config")"
    [ "$dep" = "~> $WS_MINOR" ] \
        || refuse "$pkg names posipaki_ws '$dep', not '~> $WS_MINOR'"
    [ ! -e "$pkg/_checkouts/posipaki_ws" ] \
        || refuse "remove $pkg/_checkouts/posipaki_ws: the release must depend on Hex, not a checkout"
done

TAG="v$WS_VERSION"
if git rev-parse -q --verify "refs/tags/$TAG" >/dev/null; then
    refuse "tag $TAG already exists"
fi

echo "release: posipaki_ws $WS_VERSION, posipaki_journal $JOURNAL_VERSION, posipaki_ws_cowboy $COWBOY_VERSION"
if [ "$TESTS" = 1 ]; then
    echo "release: running the tests"
    ./test/run.sh
fi

# The API can list a release before its tarball is fetchable (the npm lesson):
# wait for the artefact, not for the metadata.
hex_has() {
    curl -fsS -o /dev/null "https://repo.hex.pm/tarballs/$1-$2.tar" 2>/dev/null
}

echo "release: building posipaki_ws"
(cd posipaki_ws && "$REBAR3" hex build)

if [ "$PUBLISH" = 0 ] && ! hex_has posipaki_ws "$WS_VERSION"; then
    echo "release: dry run — posipaki_journal and posipaki_ws_cowboy build after posipaki_ws $WS_VERSION is on Hex"
    exit 0
fi

if [ "$PUBLISH" = 1 ]; then
    [ -n "${HEX_API_KEY:-}" ] || refuse "HEX_API_KEY is not set (or run 'rebar3 hex user auth' and use --publish)"
    echo "release: publishing posipaki_ws"
    (cd posipaki_ws && "$REBAR3" hex publish --yes)
    for _ in $(seq 1 30); do
        hex_has posipaki_ws "$WS_VERSION" && break
        sleep 2
    done
    hex_has posipaki_ws "$WS_VERSION" || refuse "posipaki_ws $WS_VERSION is not readable from Hex yet"
fi

for pkg in posipaki_journal posipaki_ws_cowboy; do
    echo "release: building $pkg"
    (cd "$pkg" && "$REBAR3" hex build)
done

if [ "$PUBLISH" = 0 ]; then
    echo "release: dry run; tarballs are in each package's _build/*/hex/"
    exit 0
fi

for pkg in posipaki_journal posipaki_ws_cowboy; do
    echo "release: publishing $pkg"
    (cd "$pkg" && "$REBAR3" hex publish --yes)
done

git tag -a "$TAG" -m "posipaki_ws $WS_VERSION, posipaki_journal $JOURNAL_VERSION, posipaki_ws_cowboy $COWBOY_VERSION"
git push origin "$TAG"
echo "release: $TAG is out"
