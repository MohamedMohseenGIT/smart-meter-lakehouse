#!/usr/bin/env bash
# Cut a release from main and deploy it: jobs from the release BRANCH, app from the release TAG.
#
#   ./scripts/cut_release.sh v01 [target]       # target defaults to dev
#
# Steps:
#   1. Branch release/<version> from origin/main and push it (reused if it already exists).
#   2. Tag that commit as release_<version> with a GitHub release (reused if it points there).
#   3. Deploy the bundle from a temporary checkout of the branch, so every job's Git panel
#      shows "Bundle branch release/<version> (<commit>)".
#   4. Deploy the Databricks App from the tag (scripts/deploy_app_release.sh).
#
# Branch and tag differ in name (release/v01 vs release_v01): one name for both would make
# Git refs ambiguous. Run with the repo's venv on PATH (the wheel build needs Python >= 3.10).
set -euo pipefail

VERSION="${1:?usage: $0 <version, e.g. v01> [target]}"
TARGET="${2:-dev}"
BRANCH="release/$VERSION"
TAG="release_$VERSION"
REPO_ROOT="$(git rev-parse --show-toplevel)"
cd "$REPO_ROOT"

git fetch -q origin main

# 1. Release branch: created once from main, then frozen (hotfixes go onto it via PR).
if git ls-remote --exit-code --heads origin "refs/heads/$BRANCH" >/dev/null; then
  echo "Branch $BRANCH already exists; reusing it."
else
  git push -q origin "origin/main:refs/heads/$BRANCH"
  echo "Created branch $BRANCH from main."
fi
git fetch -q origin "refs/heads/$BRANCH:refs/remotes/origin/$BRANCH"
COMMIT="$(git rev-parse "origin/$BRANCH")"

# 2. Release tag on the branch's commit.
TAG_COMMIT="$(git ls-remote origin "refs/tags/$TAG" | cut -f1)"
if [ -z "$TAG_COMMIT" ]; then
  gh release create "$TAG" --target "$COMMIT" --title "$TAG" --notes "Release $VERSION, branch $BRANCH."
  echo "Created release $TAG on $COMMIT."
elif [ "$TAG_COMMIT" != "$COMMIT" ]; then
  echo "Tag $TAG points to $TAG_COMMIT, but $BRANCH is at $COMMIT. Refusing." >&2
  exit 1
else
  echo "Tag $TAG already on $COMMIT; reusing it."
fi

# 3 + 4. Deploy from a clean checkout of the release branch (no untracked local files).
WORKDIR="$(mktemp -d)"
trap 'git -C "$REPO_ROOT" worktree remove --force "$WORKDIR" >/dev/null 2>&1 || true' EXIT
git worktree add -q -B "$BRANCH" "$WORKDIR" "origin/$BRANCH"
git -C "$WORKDIR" branch -q --set-upstream-to="origin/$BRANCH" "$BRANCH"

cd "$WORKDIR"
databricks bundle deploy -t "$TARGET"
./scripts/deploy_app_release.sh "$TAG" "$TARGET"

echo "Done: jobs on $BRANCH ($COMMIT), app on tag $TAG."
