#!/usr/bin/env bash
#
# Shared release helper (petrarca standard interface). CANONICAL TEMPLATE —
# copy into a repo's `scripts/` unchanged; put all per-repo values in
# `scripts/release.config.sh`. To take shared updates, re-copy this file.
#
# Subcommands (called from the Taskfile — see `task release:*`):
#   check                 git-state preflight (on main, clean, synced). No side effects.
#   tag <vX.Y.Z>          validate version, create annotated tag, push -> CI publishes/builds.
#   verify <vX.Y.Z>       watch the publish workflow + show published versions.
#   abort <vX.Y.Z>        delete a bad tag (local + remote).
#
# Read-only lint/format/lock verification lives in `scripts/verify.sh` (run by
# `task verify`), so this script stays package-manager agnostic.
set -euo pipefail

# Load the per-repo config (the only file that differs between repos).
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=release.config.sh
. "${SCRIPT_DIR}/release.config.sh"

err()  { echo "ERROR: $*" >&2; exit 1; }

require_version() {
  [ -n "${1:-}" ] || err "version required. Usage: task ${2} -- vX.Y.Z"
  echo "$1" | grep -Eq '^v[0-9]+\.[0-9]+\.[0-9]+$' || err "version must look like vX.Y.Z (got '$1')."
}

cmd_check() {
  local branch ahead behind last
  branch=$(git rev-parse --abbrev-ref HEAD)
  [ "$branch" = "main" ] || err "releases must be cut from 'main' (on '$branch')."
  if [ -n "$(git status --porcelain)" ]; then
    git status --short; err "working tree is dirty. Commit or stash first."
  fi
  # Update origin/main only. Do NOT fetch --tags here: a diverged local tag would
  # make fetch exit non-zero ("would clobber existing tag") and abort under set -e.
  git fetch --quiet origin main
  ahead=$(git rev-list --count origin/main..HEAD)
  behind=$(git rev-list --count HEAD..origin/main)
  [ "$behind" = "0" ] || err "local main is $behind commit(s) behind origin/main. Run 'git pull' first."
  [ "$ahead" = "0" ]  || err "local main is $ahead commit(s) ahead of origin/main. Run 'git push' first (tag must point at pushed HEAD)."
  last=$(git describe --tags --abbrev=0 2>/dev/null || echo "<none>")
  echo "OK: on main, clean, in sync with origin/main."
  echo "Last release tag: $last"
  echo "Commits since $last:"
  git log --oneline "$last"..HEAD 2>/dev/null || git log --oneline -10
  echo ""
  echo "Then: task release -- vX.Y.Z"
}

cmd_tag() {
  local ver="${1:-}"
  require_version "$ver" "release"
  git rev-parse "$ver" >/dev/null 2>&1 && err "tag '$ver' already exists. Use 'task release:abort -- $ver' first."
  echo "Tagging $ver at $(git rev-parse --short HEAD) and pushing..."
  git tag -a "$ver" -m "Release $ver"
  git push origin "$ver"
  echo "Pushed $ver. CI will publish/build and create the GitHub release."
  echo "Track with: task release:verify -- $ver"
  echo "Then curate the notes: gh release edit $ver --notes-file <notes.md>"
}

cmd_verify() {
  local ver="${1:-}" run_id
  require_version "$ver" "release:verify"
  echo "Recent workflow runs:"
  gh run list --limit 5 || true
  echo ""
  echo "Watching the latest '${PUBLISH_WORKFLOW}' run (Ctrl-C to stop)..."
  run_id="$(gh run list --workflow="${PUBLISH_WORKFLOW}" --limit 1 --json databaseId --jq '.[0].databaseId' 2>/dev/null || true)"
  [ -n "$run_id" ] && gh run watch "$run_id" || echo "(no '${PUBLISH_WORKFLOW}' run found yet)"
  echo ""
  case "$RELEASE_MODE" in
    pypi)
      for name in "${PACKAGES[@]}"; do
        echo "PyPI versions for $name:"; pip index versions "$name" 2>/dev/null || echo "  (check https://pypi.org/project/$name/)"
      done ;;
    npm)
      for name in "${PACKAGES[@]}"; do
        echo "npm versions for $name:"; npm view "$name" version 2>/dev/null || echo "  (check https://www.npmjs.com/package/$name)"
      done ;;
    docker)
      echo "Confirm the image(s) for $ver in GHCR (Packages tab of the repo/org)." ;;
    github)
      echo "Assets attached to the GitHub release $ver:"
      gh release view "$ver" --json assets --jq '.assets[].name' 2>/dev/null || echo "  (no GitHub release $ver yet)" ;;
    *) err "unknown RELEASE_MODE '$RELEASE_MODE' (use: pypi | npm | docker | github)." ;;
  esac
}

cmd_abort() {
  local ver="${1:-}"
  require_version "$ver" "release:abort"
  echo "Deleting tag $ver locally and on origin..."
  git tag -d "$ver" 2>/dev/null || echo "(no local tag $ver)"
  git push origin ":refs/tags/$ver" 2>/dev/null || echo "(no remote tag $ver)"
  echo "Done. Note: a published release CANNOT be overwritten — bump to the next version instead."
}

case "${1:-}" in
  check)  cmd_check ;;
  tag)    cmd_tag "${2:-}" ;;
  verify) cmd_verify "${2:-}" ;;
  abort)  cmd_abort "${2:-}" ;;
  *) err "unknown subcommand '${1:-}'. Use: check | tag | verify | abort" ;;
esac
