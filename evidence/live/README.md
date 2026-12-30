# Archived v1 evaluation · December 30, 2026

**Withdrawn for performance claims.** The original preprocessing retained priority text associated with the reporter type. The metrics below are kept for audit only. The operational counts and merge checks are unaffected.

[Publication](https://github.com/hari200698/supportlens/actions/runs/52813121104) and [replay](https://github.com/hari200698/supportlens/actions/runs/52814623020) produced byte-identical [evaluation](tagging.json) and [run ledger](issue_runs.json) files. The replay executed the same BigQuery merge twice, checked row counts, uniqueness and selected fields, then rolled back. It did not call Gemini again.

## Coverage and agreement

The initial load classified 500 issues with zero rejects. Predicted counts were 232 bugs, 158 feature requests, 100 tasks and 10 failing tests. The frozen split used 200 development examples and 300 holdout examples. Recognized reporter prefixes supplied type references on 209 holdout issues. Gemini agreed on 180 (86.1%, Wilson 95% interval 80.8–90.2%). The development majority class, bug, agreed on 112 (53.6%). The difference was 32.5 percentage points. Macro F1 was 0.864.

| Reporter type | Predicted bug | Feature request | Task | Failing test |
|---|---:|---:|---:|---:|
| Bug | 104 | 2 | 6 | 0 |
| Feature request | 0 | 40 | 4 | 0 |
| Task | 4 | 13 | 32 | 0 |
| Failing test | 0 | 0 | 0 | 4 |

Thirteen of 29 disagreements were tasks predicted as feature requests. Only four failing tests had a reference label. The sample is too small to generalize from a perfect score on those four.

## Component decisions

205 holdout issues had at least one mapped component label. The other 95 were excluded from component scoring. An issue may have several labels.

| Component | Reference count | Precision | Recall |
|---|---:|---:|---:|
| Python | 106 | 93.5% | 95.3% |
| Java | 84 | 84.7% | 85.7% |
| Go | 19 | 89.5% | 89.5% |
| I/O | 66 | 61.0% | 97.0% |

Use I/O as a review suggestion. Of 105 I/O predictions, 64 matched an existing label. The other 41 need review because the original labels may be incomplete. These results measure agreement with community metadata. They do not establish ground truth, generalization to other repositories or time saved by maintainers.

## Ten disagreements reviewed

I reviewed the public titles and descriptions for the first ten entries in the frozen mismatch queue. These are interpretations of the wording, not explanations of the model's internal reasoning. No scores were changed.

| Issue | Reporter → model | What makes the distinction difficult |
|---|---|---|
| [26278](https://github.com/apache/beam/issues/26278) | Bug → task | Inconsistent log output is observable, but the request lists standardization work across runners. |
| [26293](https://github.com/apache/beam/issues/26293) | Task → feature | Retrying a Kinesis subscription error changes runtime behavior while implementing planned reliability work. |
| [38554](https://github.com/apache/beam/issues/38554) | Task → feature | The issue names a new filesystem client. The parent design supplies the work breakdown. |
| [39001](https://github.com/apache/beam/issues/39001) | Bug → feature | Existing shared queues undermine bundle isolation. A new isolation mechanism would address the defect. |
| [26402](https://github.com/apache/beam/issues/26402) | Task → feature | Replacing a widget prepares for search. The ticket itself does not deliver search. |
| [38557](https://github.com/apache/beam/issues/38557) | Task → feature | Adding integration coverage is test development. The description gives little detail beyond a design link. |
| [26460](https://github.com/apache/beam/issues/26460) | Task → feature | The issue tracks implementation steps for a new structured logging capability. Both descriptions fit. |
| [36637](https://github.com/apache/beam/issues/36637) | Task → feature | GPU container maintenance would also make a new Python version available. |
| [24334](https://github.com/apache/beam/issues/24334) | Task → feature | The requested change updates notebooks to demonstrate an existing capability. |
| [26144](https://github.com/apache/beam/issues/26144) | Bug → task | A documentation gap can be reported as a defect and handled as maintenance. |

For triage, keep the reporter type visible and send task versus feature disagreements to a maintainer. A future evaluation should distinguish the implementation step from its parent capability. One legacy issue form in this sample retained a plain component field outside a checkbox. Component scores may include form hints. Audit all legacy forms and use a fresh evaluation cohort before claiming hint-free performance.

## Cost and operating limits

The published run took 431 seconds and used 347,172 input and 20,817 output tokens. The estimate for those tokens was $0.1562. Recorded token estimates across the five ledger rows total $0.16682. Unmetered attempts, BigQuery, storage and other services are outside these estimates. See Cloud Billing for actual charges.

At the end of replay, five of eight metered run reservations were consumed. The daily workflow was enabled. This snapshot contains no scheduled daily executions and makes no uptime claim.
