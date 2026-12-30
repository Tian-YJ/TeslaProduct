#!/usr/bin/env bash
set -euo pipefail

root="$(cd -- "$(dirname -- "$0")/.." && pwd)"
cd "$root"

# Keep the project's existing development Node runtime when it is not on PATH.
if [[ -d "$HOME/.nvm/versions/node/v22.23.5/bin" ]]; then
    export PATH="$HOME/.nvm/versions/node/v22.23.5/bin:$PATH"
fi

if ! command -v npm >/dev/null || [[ ! -x Back-End/.venv/bin/python ]]; then
    printf '%s\n' 'Install the Front-End and Back-End dependencies first. See README.md.' >&2
    exit 1
fi

build_only=0
rollback=''
while (($#)); do
    case "$1" in
        --build-only) build_only=1; shift ;;
        --rollback)
            if [[ $# -lt 2 ]]; then printf '%s\n' 'Specify a saved version tag.' >&2; exit 2; fi
            rollback="$2"; shift 2 ;;
        *) break ;;
    esac
done

if [[ ! -d .git ]]; then
    printf '%s\n' 'This script must run in the standalone portal repository.' >&2
    exit 1
fi

# Serializes this project's version preparation and build steps.
exec 9>.git/portal-build.lock
if ! flock -n 9; then
    printf '%s\n' 'A portal build or rollback is already in progress.' >&2
    exit 1
fi

build_portal() {
    npm --prefix Front-End ci --prefer-offline --ignore-scripts --no-audit --no-fund || return $?
    npm --prefix Front-End run test --if-present || return $?
    npm --prefix Front-End run build || return $?
    (
        cd Back-End
        .venv/bin/python -m pip install --disable-pip-version-check -r requirements.txt || exit $?
        .venv/bin/python -m pip check || exit $?
        .venv/bin/python -B -m app --help >/dev/null
    )
}

if [[ -n "$rollback" ]]; then
    if [[ ! "$rollback" =~ ^portal-(baseline|v[0-9]{8}T[0-9]{6}Z-[0-9a-f]+)$ ]] ||
       ! git show-ref --verify --quiet "refs/tags/$rollback"; then
        printf '%s\n' 'Select an existing portal version tag.' >&2
        exit 2
    fi
    if [[ -n "$(git status --short)" ]]; then
        printf '%s\n' 'Finish or save the current local changes before rolling back.' >&2
        exit 1
    fi
    previous="$(git branch --show-current)"
    previous="${previous:-$(git rev-parse HEAD)}"
    git switch --detach "refs/tags/$rollback"
    if ! build_portal; then
        git switch "$previous" 2>/dev/null || git switch --detach "$previous"
        build_portal || true
        printf '%s\n' 'The selected version failed to build. The earlier checkout was restored.' >&2
        exit 1
    fi
    version="$rollback"
else
    # Stage application sources and templates; local settings and build state are ignored.
    git add -A -- .gitignore .nvmrc README.md Front-End/src Front-End/test Front-End/index.html \
        Front-End/package.json Front-End/package-lock.json Front-End/tsconfig.json Front-End/webpack.config.cjs \
        Back-End/app Back-End/requirements.txt Back-End/.env.example Back-End/.env.production.example Back-End/deploy scripts
    version_tree="$(git write-tree)"
    build_portal
    if ! git diff --quiet || [[ "$(git write-tree)" != "$version_tree" ]]; then
        printf '%s\n' 'Sources changed during the build. Rebuild before creating a version.' >&2
        exit 1
    fi
    if ! git diff --cached --quiet; then
        git -c user.name="TeslaProduct Workspace" -c user.email="teslaproduct-workspace@localhost" \
            commit -m "${PORTAL_CHANGE_MESSAGE:-Build verified TeslaProduct portal}"
    fi
    version="$(git tag --points-at HEAD --list 'portal-v*' | tail -n 1)"
    if [[ -z "$version" ]]; then
        version="portal-v$(date -u +%Y%m%dT%H%M%SZ)-$(git rev-parse --short HEAD)"
        git tag "$version"
    fi
fi

printf 'Build version: %s\n' "$version"
flock -u 9

if ((build_only)); then
    exit 0
fi
cd Back-End
export PORTAL_BUILD_VERSION="$version"
exec .venv/bin/python -m app "$@"
