#!/usr/bin/env bash
# Run in Cloud Shell with explicit project ID and number. No secret keys.
set -euo pipefail
project=${1:?project ID}
number=${2:?project number}
repo=hari200698/supportlens
g() { gcloud --project="$project" --quiet "$@"; }
test "$(g projects describe "$project" --format='value(projectNumber)')" = "$number"
info=$(curl -fsS "https://api.github.com/repos/$repo")
rid=$(jq -er '.id' <<<"$info")
owner=$(jq -er '.owner.id' <<<"$info")
test "$(jq -r '.full_name | ascii_downcase' <<<"$info")" = "$repo"
sa="sl-issues@$project.iam.gserviceaccount.com"
member="serviceAccount:$sa"
pool="projects/$number/locations/global/workloadIdentityPools/sl-issues"
condition="assertion.repository_id=='$rid' && assertion.repository_owner_id=='$owner' && assertion.ref=='refs/heads/main' && assertion.workflow_ref=='$repo/.github/workflows/issues.yml@refs/heads/main' && assertion.event_name in ['schedule','workflow_dispatch']"
if [[ ${3:-} == disable ]]; then
  g iam workload-identity-pools providers update-oidc actions --location=global --workload-identity-pool=sl-issues --disabled
  g iam service-accounts disable "$sa"
  exit
fi
g services enable iam.googleapis.com iamcredentials.googleapis.com sts.googleapis.com bigquery.googleapis.com aiplatform.googleapis.com
g iam service-accounts describe "$sa" >/dev/null 2>&1 || g iam service-accounts create sl-issues
g iam workload-identity-pools describe sl-issues --location=global >/dev/null 2>&1 ||
  g iam workload-identity-pools create sl-issues --location=global
if ! g iam workload-identity-pools providers describe actions --location=global --workload-identity-pool=sl-issues >/dev/null 2>&1; then
  g iam workload-identity-pools providers create-oidc actions --location=global --workload-identity-pool=sl-issues \
    --issuer-uri=https://token.actions.githubusercontent.com \
    --attribute-mapping="google.subject=assertion.sub,attribute.repository_id=assertion.repository_id" \
    --attribute-condition="$condition"
fi
actual=$(g iam workload-identity-pools providers describe actions --location=global --workload-identity-pool=sl-issues --format='value(attributeCondition)')
test "$actual" = "$condition" || { echo 'Inspect existing provider condition'; exit 1; }
test "$(g iam workload-identity-pools providers list --location=global --workload-identity-pool=sl-issues --format='value(name)')" = "$pool/providers/actions"
g iam service-accounts add-iam-policy-binding "$sa" --role=roles/iam.workloadIdentityUser \
  --member="principalSet://iam.googleapis.com/$pool/attribute.repository_id/$rid" >/dev/null
g iam roles describe supportLensIssueJob >/dev/null 2>&1 ||
  g iam roles create supportLensIssueJob --title="SupportLens issue job" --permissions=aiplatform.endpoints.predict,bigquery.jobs.create,serviceusage.services.use --stage=GA
g projects add-iam-policy-binding "$project" --member="$member" --role="projects/$project/roles/supportLensIssueJob" --condition=None >/dev/null
bq --project_id="$project" --location=us-central1 query --use_legacy_sql=false \
 "CREATE SCHEMA IF NOT EXISTS \`$project.supportlens\` OPTIONS(location='us-central1');
 GRANT \`roles/bigquery.dataEditor\` ON SCHEMA \`$project.supportlens\` TO '$member';"
echo 'Ready. Wait for IAM propagation before the smoke test.'
