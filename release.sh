#!/usr/bin/env bash
# Build, test and optionally publish both packages.
#
#   ./release.sh              dry run: test, build the tarballs, publish nothing
#   ./release.sh --publish    also push both to Hex and tag the release
#   ./release.sh --skip-tests build and publish without the test gate
#
# Both packages carry the same version, and the journal's dependency on
# posipaki_ws names it exactly; the tag is v<version>.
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
WS_VERSION="$(version_of posipaki_ws/src/posipaki_ws.app.src)"
JOURNAL_VERSION="$(version_of posipaki_journal/src/posipaki_journal.app.src)"
[ -n "$WS_VERSION" ] || refuse "cannot read the posipaki_ws version"
[ "$WS_VERSION" = "$JOURNAL_VERSION" ] || refuse "the packages disagree: $WS_VERSION vs $JOURNAL_VERSION"
DEP="$(sed -n 's/.*{posipaki_ws, "\([^"]*\)"}.*/\1/p' posipaki_journal/rebar.config | head -1)"
case "$DEP" in
    "$WS_VERSION"|"~> 0.1") : ;;
    *) refuse "posipaki_journal's dependency '$DEP' does not take posipaki_ws $WS_VERSION" ;;
esac

[ ! -e posipaki_journal/_checkouts/posipaki_ws ] \
    || refuse "remove posipaki_journal/_checkouts/posipaki_ws: the release must depend on Hex, not a checkout"

TAG="v$WS_VERSION"
if git rev-parse -q --verify "refs/tags/$TAG" >/dev/null; then
    refuse "tag $TAG already exists"
fi

echo "release: posipaki_ws $WS_VERSION, posipaki_journal $JOURNAL_VERSION"
if [ "$TESTS" = 1 ]; then
    echo "release: running the tests"
    ./test/run.sh
fi

echo "release: building the packages"
(cd posipaki_ws && "$REBAR3" hex build)
(cd posipaki_journal && "$REBAR3" hex build)

if [ "$PUBLISH" = 0 ]; then
    echo "release: dry run; tarballs are in each package's _build/*/hex/"
    exit 0
fi

[ -n "${HEX_API_KEY:-}" ] || refuse "HEX_API_KEY is not set (or run 'rebar3 hex user auth' and use --publish)"
echo "release: publishing"
(cd posipaki_ws && "$REBAR3" hex publish --yes)
(cd posipaki_journal && "$REBAR3" hex publish --yes)

git tag -a "$TAG" -m "posipaki_ws and posipaki_journal $WS_VERSION"
git push origin "$TAG"
echo "release: $TAG is out"
