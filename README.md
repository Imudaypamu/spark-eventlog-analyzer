# 🔥 Spark Event Log Analyzer

![VS Code](https://img.shields.io/badge/VS%20Code-%5E1.85-007ACC?logo=visualstudiocode) ![License](https://img.shields.io/badge/license-MIT-green) ![Dependencies](https://img.shields.io/badge/runtime%20deps-0-brightgreen) ![Spark](https://img.shields.io/badge/Apache%20Spark-2.4%E2%80%933.5-E25A1C?logo=apachespark&logoColor=white)

**Spark Event Log Analyzer is the Spark History Server, right inside VS Code, with an automated performance review on top.** Point it at any Spark event log from Amazon EMR, AWS Glue, EKS, Databricks, Dataproc or on-prem YARN. It shows where time and money went, and why.

> "Why did last night's job take 3 hours?" One stage had a 10× skewed task that spilled 1.4 GB, and an executor was killed for exceeding memory. Now you know in 5 seconds.

© 2026 Imudaypamu · Source: [github.com/Imudaypamu/spark-eventlog-analyzer](https://github.com/Imudaypamu/spark-eventlog-analyzer)

---

## Features

### ⚡ Fast, streaming parser
- Reads **plain JSON-lines**, **gzip (`.gz`)** and **rolling `eventlog_v2_*` directories**. In-progress logs work too.
- Streams line by line, so multi-GB logs never load into memory at once. A progress bar shows bytes processed.
- Detects event logs automatically: open one in the editor and click **Analyze in dashboard**.

### 📊 The dashboard
| Tab | What you get |
|---|---|
| **Overview** | KPIs (health score, wall-clock time, tasks, executors, **cluster utilisation**, IO, shuffle, spill, GC). A stage timeline (Gantt) with skewed and failed stages highlighted. **Running tasks vs available cores**, so you can see idle capacity you're paying for. A job timeline, the slowest stages, and data volume per stage. |
| **Insights** | Ranked tuning advice with the reason and a concrete fix for each. |
| **Stages** | Every stage with duration, tasks, median and max task time, **skew factor**, input, shuffle R/W, spill and GC. Click a stage for its **task duration histogram**, quantiles (min/p25/median/p75/p95/max), data skew, fetch wait, peak memory and call site. |
| **Jobs** | Result, duration, stages, linked SQL execution and failure message. |
| **Executors** | Task time per executor, utilisation, GC, shuffle, and why executors were removed. Includes a chart of **task failure reasons**. |
| **SQL** | All DataFrame/SQL executions with duration and jobs. Click one to view its **physical plan**. |
| **Configuration** | Searchable Spark properties. Tuning-relevant keys are tagged, and secrets are masked. |

### 🧠 Automated insights
| Category | Detects |
|---|---|
| Reliability | Failed jobs and stages, **stage retries** (fetch failures), failed task attempts with grouped reasons, **lost executors** (YARN memory kills, exit 137/143, preemption, heartbeat timeouts), large driver results |
| Performance | **Data skew** (max/median task time ≥ 4× and data-size skew), **disk spill** per stage, **high GC** (≥ 10%/20%), **tiny tasks** (too many partitions), **under-parallelised** stages |
| Cost | **Low cluster utilisation**: core-seconds paid for but idle (right-size Glue DPUs or EMR fleets) |
| Config | AQE disabled, Java serializer, default 200 shuffle partitions on large shuffles, speculation off with stragglers |

Every insight includes a concrete fix, such as `spark.sql.adaptive.skewJoin.enabled`, `memoryOverhead`, partition sizing or salting.

### 📤 Export
- **Markdown report** for incident reviews or pull requests.
- **Summary JSON** of all computed metrics, for your own tooling or trend tracking.

---

## Getting event logs

| Platform | Where |
|---|---|
| Amazon EMR | `spark.eventLog.dir`, typically `s3://<bucket>/spark-history/` or `hdfs:///var/log/spark/apps`. Download with `aws s3 cp`. |
| AWS Glue | Enable **Spark UI** in job settings. Logs are written to the S3 path you choose. |
| Databricks | Cluster → Logging → destination, under `eventlog/` |
| Spark on Kubernetes / YARN | `spark.eventLog.enabled=true` and `spark.eventLog.dir=...` |

> Logs compressed with lz4/zstd/snappy (`spark.eventLog.compress=true`) must be decompressed first. Gzip works directly.

## Commands

| Command | Description |
|---|---|
| `Spark Event Log: Analyze Event Log…` | Pick a file or an `eventlog_v2_*` folder. Also in the Explorer context menu. |
| `Spark Event Log: Open Sample Event Log` | Explore a realistic built-in sample |
| `Spark Event Log: Open Recent Event Log…` | Reopen one of the last 8 logs |

## Sample
[`samples/nightly-sales-etl.eventlog.gz`](samples/) is a schema-accurate Spark 3.5 event log. It includes skew, spill, a lost executor, a failed task, tiny tasks and SQL executions. Regenerate it with `python samples/generate_sample_eventlog.py`.

## Privacy
Everything is computed locally. Event logs never leave your machine.

<!-- common:start -->
## Installation

**From a release (recommended)**

1. Download `spark-eventlog-analyzer-x.y.z.vsix` from the [Releases](https://github.com/Imudaypamu/spark-eventlog-analyzer/releases) page.
2. In VS Code, open the Extensions view → `⋯` menu → **Install from VSIX…** and pick the file.
   Or from a terminal: `code --install-extension spark-eventlog-analyzer-1.0.0.vsix`

**From source**

```bash
git clone https://github.com/Imudaypamu/spark-eventlog-analyzer.git
cd spark-eventlog-analyzer
code .        # then press F5 to launch an Extension Development Host
```

The extension is written in plain JavaScript with **zero runtime dependencies**. There's no `npm install` and no build step.

## Development

| Task | Command |
|---|---|
| Run unit tests | `node test/run.js` (or `npm test`) |
| Debug the extension | Open the folder in VS Code and press **F5** |
| Build a `.vsix` | `npx @vscode/vsce package` |
| Publish to the Marketplace | `npx @vscode/vsce publish` (requires a publisher + PAT) |

Project layout:

```
extension.js      # activation, commands, providers
lib/              # analysis engine (unit-tested, no VS Code dependency) + webview helper
media/            # dashboard UI: app.js, ui.css and charts.js (self-contained SVG charts, no CDN)
samples/          # example inputs to try the extension instantly
test/             # zero-dependency unit tests
```

## Branching model

| Branch | Purpose |
|---|---|
| `main` | Stable, released code. Every commit is tagged and shippable. |
| `develop` | Integration branch. Feature branches merge here first. |
| `release` | Release staging: version bumps, changelog and final QA before merging into `main`. |

Workflow: `feature/*` → `develop` → `release` → `main` (tagged `vX.Y.Z`).

## License

[MIT](LICENSE) · © 2026 Imudaypamu · Source: [github.com/Imudaypamu/spark-eventlog-analyzer](https://github.com/Imudaypamu/spark-eventlog-analyzer)
<!-- common:end -->
