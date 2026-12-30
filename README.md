# SupportLens

[![Verify SupportLens](https://github.com/hari200698/supportlens/actions/workflows/check.yml/badge.svg)](https://github.com/hari200698/supportlens/actions/workflows/check.yml)

**Which support tickets keep coming back to the same team?** Across 24,918 tickets, 1,962 returned to a previous team immediately after a transfer to another team. The most frequent route was Group 70 to Group 20 and back to Group 70. Those 337 returns had a median 25.4 hours away. Reviewing a sample with both teams would help separate required approvals from misrouting.

| Question | Evidence |
| --- | --- |
| Can every input be accounted for? | [153,702 published and 10 quarantined](evidence/full.json) |
| How often did search return nothing? | [33 of 3,000 replayed questions](evidence/metrics.json) |
| Did a correction and a late event survive a crash? | [Incremental and full builds matched](evidence/recovery.json) |
| Did the managed pipeline preserve deliberate retries? | [25,017 deliveries and zero discrepancies](evidence/managed.json) |

## GitHub issue classification pilot

The [issue pipeline](ISSUES.md) uses Apache Beam on GitHub Actions, Gemini 3.5 Flash-Lite on Vertex AI and a transactional BigQuery merge. The [first live batch](evidence/live/issue_runs.json) processed 500 public Apache Beam issues in 431 seconds with zero rejects. Replaying the merge twice in a rolled-back transaction passed the integrity checks.

**Corrected evaluation.** After removing form hints, Gemini agreed with the reporter on **179 of 209 scored issues (85.6%)** versus 112 of 209 (53.6%) for the majority baseline. The other 91 of 300 holdout issues lacked a recognized type. This repeats the original evaluation on the same IDs after reviewing earlier mismatches. The original score is withdrawn. [Paired results and limitations](evidence/v2/README.md)

## Architecture

~~~mermaid
flowchart TD
  A[ServiceNow audit history] --> C[Beam validation and counting]
  B[Instrumented HTTP search] --> C
  C --> D[SQLite version store]
  D --> E[DuckDB and dbt tests]
  E --> F[Published dashboards]
  D --> G[Redacted trial subset]
  G --> H[Pub/Sub]
  H --> I[Dataflow]
  I --> J[BigQuery reconciliation]
~~~

The cloud branch verifies delivery against the local reference. The [windowing test](test_streaming.py) exercises late arrivals and deduplication separately. The [10 million ID benchmark](evidence/beam_load.json) uses repeated incident templates with distinct replay IDs on one local worker.

## Managed trial

The managed trial reconciled 25,017 Pub/Sub deliveries in BigQuery through Dataflow. All 100 deliberate repeats were preserved. The controller reported zero missing and zero extra rows, a successful drain and clearance of all tracked temporary resources. See [managed evidence](evidence/managed.json). Two workers were requested. Actual concurrency, billing and recovery from a live worker failure remain unverified.

See [V3.md](V3.md) for measured results, architecture, limitations and the private trial instructions.

SupportLens processes ServiceNow audit updates and versioned events from a local Microsoft Q&A search application. A support lead can inspect team handoffs, a search engineer can isolate empty or slow requests, and a data engineer can reconcile quarantined records against each release.

Open **evidence/support.html** in a browser after extracting the archive. The three linked pages are static snapshots. Measured results, environment information and test receipts are in evidence/. The historical sources are independent and have no shared customer identity. No user adoption, satisfaction, ticket prevention or causal claim follows from the replay.

## Reproduce the bounded run

Use Python 3.12 with SQLite FTS5. Download the two archives to inputs/ or your Downloads directory, keeping the original filenames. Raw data and private telemetry are excluded from the package.

* [UCI event log ZIP](https://archive.ics.uci.edu/static/public/498/incident+management+process+enriched+event+log.zip). Amaral, Fantinato and Peres (2018), [DOI](https://doi.org/10.24432/C57S4H), CC BY 4.0. Filtered, reordered and aggregated.
* [Microsoft Q&A ZIP](https://github.com/microsoft/Microsoft-Q-A-MSQA-/archive/refs/heads/main.zip). [MSQA](https://github.com/microsoft/Microsoft-Q-A-MSQA-), dataset under CDLA Permissive 2.0. Only the data CSV is read. Branch archives can change. Compare SHA-256 fingerprints with evidence/manifest.json.

From the extracted folder in PowerShell:

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe run.py --verify
```

Omit --verify to skip fault injection and performance tests. Run service.py to open the loopback search service at http://127.0.0.1:8766. Stop the service before publishing a snapshot. Default runs reuse the saved questions and events. Use a fresh directory to compare independent workloads. Run only one publisher at once. real/CURRENT names the published directory. Previous releases stay on disk for inspection. No cloud account is required.

## Application instrumentation

prepare.py deterministically holds back 3,000 unique questions. It verifies disjoint IDs, normalized full text and titles against the 29,236 searchable entries. The manifest reports the original source count before the split. service.py replays the first 300 characters through a single HTTP worker, one request at a time. Azure and M365 use source flags, with Azure taking precedence. Other and Unknown distinguish tagged and untagged remaining questions. The search engine ranks up to 40 SQLite BM25 candidates by title overlap and accepts up to three above a 25% overlap floor. Empty results reflect this threshold. Human judgments would be needed to measure answer quality.

Every event carries schema version, app version, run ID, request ID, event ID, epoch nanoseconds, traffic type and topic. Received records length, retrieved records candidate count, ranked records top score, returned records IDs and total server preparation time, failed records stage and safe error class, and feedback records a choice. Returned means the response is ready, not that the client saw it. No raw query or answer is logged. Public text is retained separately in the local source database. The local service retries identical serialized events after a sink outage. Its 512-event memory queue is best effort. Overflow or process death can lose pending logs. The latency trial preceded the queue hardening.

## Shared processing and recovery

pipeline.py wraps both sources in one JSON Lines contract with source, generation and data. Source-specific schema checks feed the same version store. Incident identity is ticket, revision and update timestamp. Five ticket/revision pairs collide in the original log. Including time distinguishes them. If that time itself is corrected, upstream reconciliation is required. Search identity uses an event UUID. Immutable source generation orders versions, never load time. The public snapshot is generation 1. An upstream correction must increment it. A conflict within one generation is quarantined. A higher generation can represent a deliberate reversion. Versions retain history, and current_events selects the highest accepted generation.

Run pipeline.py --delta FILE for a batch of complete event envelopes. Count decoded deliveries as newly published winners plus duplicates plus superseded incoming versions plus quarantined rows. Unreadable lines are tracked separately. Prior versions displaced by winners are a separate diagnostic. Late counts new identities earlier than their entity's prior latest timestamp. The initial load has no prior watermark.

Each run stages a private SQLite and DuckDB snapshot. dbt replaces transition and case rows for affected tickets, including the full earlier history of each changed ticket. The input export, handoffs, search and health views still scan or rebuild in full. Publication swaps the CURRENT pointer only after validation and rendering. Interrupted staging directories remain outside the pointer. A single-machine snapshot cannot guarantee durable distributed recovery.

## Verification and limits

* recovery.py isolates an injected correction and late event, forces a child exit after 100 input lines and compares the retry against a full rebuild using bidirectional set differences over both event tables and multiset differences over six dbt models.
* beam_run.py checks the initial snapshot with Apache Beam DirectRunner. It shares normalization, independently groups event identities and compares complete canonical records and reject counts with SQLite. The separate bounded.py Beam pipeline now feeds the SQLite publisher and dbt. Same-generation conflicts fail the Beam verifier. Run verification before applying deltas.
* beam_recovery.py exits a Beam process during mapping, moves 1,000 lines to the end and adds 1,000 duplicate deliveries. Restart begins at the start of the file. It tests whole-job replay, not streaming checkpoints.
* scale.py cycles the bounded raw file in memory to 10 million deliveries and collapses identical bytes before validated ingestion. It preserves each reject. Timing includes compression, validation, publication and dbt. Final parity checks occur outside the timer. Peak memory covers the parent process, excluding dbt subprocesses. bench.py separately times only DuckDB delivery expansion and deduplication of prevalidated fingerprints. Neither measures unique-event capacity or managed Dataflow throughput.
* Run recovery and scale on the initial unmodified replay. See V3.md for the updated verification runs. Synthetic corrections and retries stay separate from reported operational findings. The local benchmarks use no cloud resources.
