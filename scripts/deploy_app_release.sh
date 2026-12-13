#!/usr/bin/env bash
# Deploy a GitHub release tag of the serving API (api/) to its Databricks App.
#
#   scripts/deploy_app_release.sh <release-tag> [target]
#   scripts/deploy_app_release.sh release_v00 dev
#
# Run `databricks bundle deploy -t <target>` first: the bundle owns the app, its repo link and its
# settings. This script only chooses WHICH RELEASE runs. Rollback = run it with the previous tag.
set -euo pipefail

TAG="${1:?usage: $0 <release-tag> [target]}"
TARGET="${2:-dev}"
APP_KEY="meter_api"          # key under resources.apps in resources/serving_api.app.yml
SRC_PATH="api"               # folder of the app inside the repository

# 1. Read the app name, repo and settings from the bundle (single source of truth).
export SUMMARY APP_KEY TAG SRC_PATH
SUMMARY="$(databricks bundle summary -t "$TARGET" -o json 2>/dev/null)"
eval "$(python3 <<'PY'
import json, os, re, shlex
s = json.loads(os.environ["SUMMARY"])
app = s["resources"]["apps"][os.environ["APP_KEY"]]
schemas = s["resources"].get("schemas", {})

def resolve(v):  # the summary leaves ${resources.schemas.X.name} unresolved; fill it in
    return re.sub(r"\$\{resources\.schemas\.(\w+)\.name\}", lambda m: schemas[m.group(1)]["name"], v)

env = [{"name": e["name"], "value": resolve(e["value"])} for e in app.get("config", {}).get("env", [])]
body = {"git_source": {"tag": os.environ["TAG"], "source_code_path": os.environ["SRC_PATH"]},
        "mode": "SNAPSHOT", "env_vars": env}
print("APP_NAME=" + shlex.quote(app["name"]))
print("REPO_URL=" + shlex.quote(app.get("git_repository", {}).get("url", "")))
print("BODY=" + shlex.quote(json.dumps(body)))
PY
)"
[ -n "$REPO_URL" ] || { echo "No git_repository on the app in the bundle. Run: databricks bundle deploy -t $TARGET"; exit 1; }

# 2. The tag must exist on GitHub: a release is an immutable tag, never a laptop folder.
git ls-remote --exit-code --tags "$REPO_URL" "refs/tags/$TAG" >/dev/null \
  || { echo "Tag $TAG not found in $REPO_URL. Create the release on GitHub first."; exit 1; }

# 3. Start the deployment from GitHub.
echo "Deploying $TAG ($REPO_URL, folder $SRC_PATH) to app $APP_NAME ..."
DEP_ID="$(databricks api post "/api/2.0/apps/$APP_NAME/deployments" --json "$BODY" 2>/dev/null \
  | python3 -c 'import json, sys; print(json.load(sys.stdin)["deployment_id"])')"

# 4. Wait for THIS deployment and report exactly which commit is live.
while :; do
  read -r S C <<<"$(databricks api get "/api/2.0/apps/$APP_NAME/deployments/$DEP_ID" 2>/dev/null | python3 -c '
import json, sys
d = json.load(sys.stdin)
print(d["status"]["state"], (d.get("git_source") or {}).get("resolved_commit", "-"))')"
  [ "$S" = "IN_PROGRESS" ] || break
  sleep 10
done
echo "Deployment $DEP_ID $S: tag $TAG, commit $C"
[ "$S" = "SUCCEEDED" ]
