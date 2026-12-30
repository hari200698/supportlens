# Incremental GitHub issue triage

This branch of SupportLens uses Apache Beam DirectRunner on a GitHub Actions runner. The separate Dataflow trial does not measure this workflow.

## Execution contract

1. Read the last successful run start, subtract an hour, request all issues by descending update time and deduplicate by number. Stop on incomplete pagination. Filter bots and pull requests. Re-fetch unresolved rejects even if their update is older. The initial cohort uses 500 recent eligible issues. Pagination is not snapshot-isolated.
2. In Beam, validate metadata and remove known type prefixes, form headings, checkbox answers and HTML comments. Only cleaned text goes to Vertex AI. Redaction is heuristic. Never submit private data. Bound payloads and flag truncation. Store no bodies in BigQuery.
3. Reuse a prediction only for a matching cleaned content hash, prompt version and model. Labels, timestamps and state still update. Increment the version when preprocessing or truncation changes. Source text is untrusted. The model has no tools. Verify enums and verbatim error snippets.
4. Validate the exact set of IDs and count all outcomes. A fatal error or rejection rate above 10% blocks publication. A stage expires after six hours even if cleanup fails. Write rejects, merge current rows, freeze the initial evaluation cohort and update the run ledger in one transaction. The merge ignores older versions. A crash before commit can leave a reserved run, which consumes the reservation but cannot move the checkpoint. No concurrent writers outside this workflow.
5. Download the issue-metrics artifact from Actions. The operations summary reports freshness via run times, reuse, rejections, model attempts, measured tokens, estimates and current label counts. A count of metered calls below total calls signals incomplete cost telemetry. A failed run before report generation is visible in issue_runs or the Actions logs.

## Evaluation

The versioned prompt is fixed before the first full pass. A fixed seed splits sorted IDs into 200 development and 300 holdout rows. The majority baseline uses the development partition only. The cohort stores initial predictions and metadata separately so subsequent label edits cannot change the score. Type agreement uses recognized reporter prefixes. Component precision and recall use issues with at least one mapped component label. Missing labels are imperfect negatives. Report denominators, exclusions, confusion matrix, supported-class macro F1 and Wilson interval. The interval assumes independent samples. Related issues can violate this assumption. The 500 most recently updated issues are not a random historical sample.

The [ten-case review](evidence/live/README.md) documents the most common confusion and a legacy form limitation. Do not tune against this holdout. If the prompt changes, evaluate on a fresh disjoint sample. No human-verified accuracy is claimed.

## Operator guide

Run bash cloud/issue_setup.sh PROJECT_ID PROJECT_NUMBER from an authenticated Cloud Shell on a dedicated project. The setup grants a dataset editor binding, a custom job and prediction role and a federated identity restricted to the expected repository, owner, workflow, main branch and allowed events. No service account key. Run the same command with a final disable argument to disable the provider and service account. This preserves the dataset and IAM configuration.

Set repository variables SL_PROJECT and SL_NUMBER. Run workflow issues.yml on main in smoke mode first. This tests 20 real issues and records only run metrics. Next choose publish to classify the initial cohort, then replay to run the merge twice and roll it back after integrity checks. Only after success, set ISSUES_DAILY to enabled for 13:17 UTC. Delete this variable to stop scheduled processing.

A maximum of eight metered runs includes failed reservations, smoke and publication. Initial allowance is 650 attempts, smoke 60 and each delta up to 150. There is also a 2,000-attempt overall ceiling. DirectRunner is pinned to one in-memory worker for process-local accounting. Do not increase parallelism without a shared quota service. A stalled run can require manual investigation. Audit existing runs before retrying. The ledger is an application safeguard, not a Cloud Billing cap.

[Vertex global pricing](https://cloud.google.com/vertex-ai/generative-ai/pricing) for Gemini 3.5 Flash-Lite was checked on December 30, 2026. Estimates use $0.30 per million input tokens and $2.50 per million output tokens including reasoning. A planning scenario of 6,000 input and 512 output tokens per call costs $6.16 for 2,000 calls. Input is byte-limited, not token-metered upfront. Recheck prices, external charges and billing lag before enabling. BigQuery query jobs set a 500 MB billing limit per job. Storage persists and must be managed separately.

## Verification

Run python -m unittest -v test_issues with the full project dependencies. The operational workflow uses requirements-issues.txt and skips the DuckDB-only SQL test. CI runs the entire suite. Tests cover malformed inputs, pagination, answer stripping, the exact rejection boundary, rate limits, authorization failure, cache invalidation, cohort isolation and executing the merge twice with a stale update. Mocked authentication failures are intentional. Do not rotate production credentials to simulate outages.
