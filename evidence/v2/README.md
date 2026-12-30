# Corrected issue classification evaluation

[Run 52819576898](https://github.com/hari200698/supportlens/actions/runs/52819576898) tagged all 300 original holdout issues again without reusing predictions. The run took 235 seconds and estimated $0.0926 in model charges. [Run ledger](issue_runs.json) · [Evaluation report](tagging.json)

The original preprocessing retained priority wording that could disclose the issue type. Version 2 strips priority, failure and plain component fields. All 300 refetched inputs matched their original hashes when processed with the old cleaning rules. Reference labels were frozen. Reviewers had already inspected ten disagreements, so this comparison does not establish performance on a new sample.

Of 209 issues with a recognized reporter type, 177 matched in both runs, three matched only in v1, two matched only in v2 and 27 matched neither time. That is one fewer match overall. The difference cannot isolate the effect of the form wording from other preprocessing changes or model variation.

| Measure | Corrected result |
|---|---:|
| Reporter agreement | 179/209 (85.6%) |
| Wilson 95% interval | 80.2–89.8% |
| Majority baseline | 112/209 (53.6%) |
| Macro F1 | 0.859 |
| Excluded from type scoring | 91/300 |

The largest disagreement was 11 tasks predicted as feature requests. Component scoring included 205 issues with mapped labels. I/O predictions matched 65 of 66 labeled positives, but only 65 of 110 predictions had a matching label. Keep I/O suggestions under review. Community labels can be incomplete.

The rescore is separate from production ingestion. It leaves current rows and the incremental checkpoint untouched. No scheduled daily successes had been recorded at this snapshot.
