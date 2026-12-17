"""
Generates samples/nightly-sales-etl.eventlog.gz: a synthetic but schema-accurate Spark 3.5 event log
(the same JSON-lines format the Spark History Server reads). It includes data skew, disk spill,
a lost executor, a failed task attempt, tiny tasks and SQL executions, so every dashboard panel
has something to show.

    python samples/generate_sample_eventlog.py
"""
import gzip, json, random
from pathlib import Path

random.seed(42)
T0 = 1734300000000
out = []
emit = out.append

props = {
    "spark.app.name": "nightly-sales-etl", "spark.master": "yarn", "spark.submit.deployMode": "cluster",
    "spark.executor.memory": "12g", "spark.executor.cores": "4", "spark.executor.instances": "6",
    "spark.driver.memory": "8g", "spark.sql.adaptive.enabled": "true", "spark.sql.shuffle.partitions": "200",
    "spark.dynamicAllocation.enabled": "false", "spark.eventLog.enabled": "true", "spark.eventLog.dir": "s3://acme-logs/spark-history/",
    "spark.hadoop.fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem", "spark.sql.sources.partitionOverwriteMode": "dynamic",
}
emit({"Event": "SparkListenerLogStart", "Spark Version": "3.5.1"})
emit({"Event": "SparkListenerEnvironmentUpdate", "JVM Information": {"Java Version": "17.0.9 (Amazon.com Inc.)", "Java Home": "/usr/lib/jvm/java-17-amazon-corretto"},
      "Spark Properties": props, "System Properties": {"os.name": "Linux"}, "Classpath Entries": {}})
emit({"Event": "SparkListenerApplicationStart", "App Name": "nightly-sales-etl", "App ID": "application_1734300000000_0042", "Timestamp": T0, "User": "hadoop"})
emit({"Event": "SparkListenerBlockManagerAdded", "Block Manager ID": {"Executor ID": "driver", "Host": "ip-10-0-1-10.ec2.internal", "Port": 41000}, "Maximum Memory": 4_500_000_000, "Timestamp": T0 + 500})

executors = {}
def add_exec(eid, t):
    executors[eid] = {"slots": [t] * 4, "alive": True}
    emit({"Event": "SparkListenerExecutorAdded", "Timestamp": t, "Executor ID": str(eid),
          "Executor Info": {"Host": f"ip-10-0-2-{10 + eid}.ec2.internal", "Total Cores": 4, "Log Urls": {}}})
for e in range(1, 7):
    add_exec(e, T0 + 8000 + e * 300)

task_id = [0]
def run_stage(stage_id, job_id, name, n, start, dur_fn, metrics_fn, fail_index=None, details=""):
    emit({"Event": "SparkListenerStageSubmitted", "Stage Info": {"Stage ID": stage_id, "Stage Attempt ID": 0, "Stage Name": name, "Number of Tasks": n,
          "Submission Time": start, "Details": details or f"org.apache.spark.sql.Dataset.{name.split(' ')[0]}(Dataset.scala:3500)"}, "Properties": {}})
    end = start
    for i in range(n):
        live = [k for k, v in executors.items() if v["alive"]]
        eid, slot = min(((k, s) for k in live for s in range(4)), key=lambda ks: executors[ks[0]]["slots"][ks[1]])
        launch = max(start, executors[eid]["slots"][slot]) + random.randint(1, 15)
        d = int(dur_fn(i))
        finish = launch + d
        executors[eid]["slots"][slot] = finish
        end = max(end, finish)
        m = metrics_fn(i, d)
        failed = fail_index is not None and i == fail_index
        reason = {"Reason": "ExecutorLostFailure", "Executor ID": str(eid), "Exit Caused By App": True,
                  "Loss Reason": "Container killed by YARN for exceeding physical memory limits. 14.2 GB of 14 GB physical memory used."} if failed else {"Reason": "Success"}
        emit({"Event": "SparkListenerTaskEnd", "Stage ID": stage_id, "Stage Attempt ID": 0, "Task Type": "ResultTask" if "save" in name or "count" in name else "ShuffleMapTask",
              "Task End Reason": reason,
              "Task Info": {"Task ID": task_id[0], "Index": i, "Attempt": 0, "Partition ID": i, "Launch Time": launch, "Executor ID": str(eid),
                            "Host": f"ip-10-0-2-{10 + eid}.ec2.internal", "Locality": "PROCESS_LOCAL", "Speculative": False, "Getting Result Time": 0,
                            "Finish Time": finish, "Failed": failed, "Killed": False, "Accumulables": []},
              "Task Metrics": {"Executor Deserialize Time": random.randint(2, 40), "Executor Deserialize CPU Time": 0, "Executor Run Time": max(1, d - 20),
                               "Executor CPU Time": int(d * 0.7 * 1e6), "Peak Execution Memory": m.get("peak", 0), "Result Size": m.get("result", 2500),
                               "JVM GC Time": m.get("gc", int(d * 0.03)), "Result Serialization Time": 1,
                               "Memory Bytes Spilled": m.get("memspill", 0), "Disk Bytes Spilled": m.get("diskspill", 0),
                               "Shuffle Read Metrics": {"Remote Blocks Fetched": 10, "Local Blocks Fetched": 4, "Fetch Wait Time": m.get("fetch", 0),
                                                        "Remote Bytes Read": int(m.get("sread", 0) * 0.8), "Remote Bytes Read To Disk": 0,
                                                        "Local Bytes Read": int(m.get("sread", 0) * 0.2), "Total Records Read": m.get("srec", 0)},
                               "Shuffle Write Metrics": {"Shuffle Bytes Written": m.get("swrite", 0), "Shuffle Write Time": 1000, "Shuffle Records Written": m.get("swrec", 0)},
                               "Input Metrics": {"Bytes Read": m.get("input", 0), "Records Read": m.get("irec", 0)},
                               "Output Metrics": {"Bytes Written": m.get("output", 0), "Records Written": m.get("orec", 0)},
                               "Updated Blocks": []}})
        task_id[0] += 1
        if failed:  # retry on another executor
            d2 = int(dur_fn(i))
            eid2 = [k for k in executors if k != eid and executors[k]["alive"]][0]
            l2 = finish + 50
            emit({"Event": "SparkListenerTaskEnd", "Stage ID": stage_id, "Stage Attempt ID": 0, "Task Type": "ResultTask", "Task End Reason": {"Reason": "Success"},
                  "Task Info": {"Task ID": task_id[0], "Index": i, "Attempt": 1, "Partition ID": i, "Launch Time": l2, "Executor ID": str(eid2), "Host": f"ip-10-0-2-{10 + eid2}.ec2.internal",
                                "Locality": "ANY", "Speculative": False, "Getting Result Time": 0, "Finish Time": l2 + d2, "Failed": False, "Killed": False, "Accumulables": []},
                  "Task Metrics": {"Executor Run Time": d2, "Executor CPU Time": int(d2 * 0.7e6), "JVM GC Time": int(d2 * 0.03), "Result Size": 2500,
                                   "Memory Bytes Spilled": 0, "Disk Bytes Spilled": 0, "Output Metrics": {"Bytes Written": m.get("output", 0), "Records Written": m.get("orec", 0)}}})
            task_id[0] += 1
            end = max(end, l2 + d2)
    emit({"Event": "SparkListenerStageCompleted", "Stage Info": {"Stage ID": stage_id, "Stage Attempt ID": 0, "Stage Name": name, "Number of Tasks": n,
          "Submission Time": start, "Completion Time": end + 20, "Accumulables": []}})
    return end + 20

def job(job_id, stage_defs, start, sql_id=None, desc=None):
    p = {"spark.job.description": desc} if desc else {}
    if sql_id is not None:
        p["spark.sql.execution.id"] = str(sql_id)
    emit({"Event": "SparkListenerJobStart", "Job ID": job_id, "Submission Time": start, "Stage IDs": [s[0] for s in stage_defs],
          "Stage Infos": [{"Stage ID": s[0], "Stage Attempt ID": 0, "Stage Name": s[1], "Number of Tasks": s[2]} for s in stage_defs], "Properties": p})
    t = start
    for s in stage_defs:
        t = run_stage(s[0], job_id, s[1], s[2], t, s[3], s[4], *s[5:])
    emit({"Event": "SparkListenerJobEnd", "Job ID": job_id, "Completion Time": t + 10, "Job Result": {"Result": "JobSucceeded"}})
    return t + 10

MB = 1024 * 1024
t = T0 + 12000
t = job(0, [(0, "csv at NativeMethodAccessorImpl.java:0", 40, lambda i: random.gauss(2500, 400),
             lambda i, d: {"input": 32 * MB, "irec": 250000})], t, desc="schema inference: orders.csv")

plan0 = "AdaptiveSparkPlan isFinalPlan=true\n+- HashAggregate(keys=[region#33], functions=[sum(amount#12)])\n   +- Exchange hashpartitioning(region#33, 200)\n      +- SortMergeJoin [customer_id#11L], [customer_id#30L], Inner\n         :- FileScan parquet sales.orders\n         +- FileScan csv sales.customers"
emit({"Event": "org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionStart", "executionId": 0, "description": "INSERT OVERWRITE curated.sales_by_region SELECT region, sum(amount) ...",
      "details": "org.apache.spark.sql.DataFrameWriter.saveAsTable(DataFrameWriter.scala:630)", "physicalPlanDescription": plan0, "sparkPlanInfo": {}, "time": t, "modifiedConfigs": {}})
s0 = t
skew_at = 117
t = job(1, [
    (1, "parquet at sales_etl.py:42", 200, lambda i: random.lognormvariate(8.6, 0.25), lambda i, d: {"input": 128 * MB, "irec": 1_100_000, "swrite": 48 * MB, "swrec": 1_100_000}),
    (2, "csv at sales_etl.py:47", 20, lambda i: random.gauss(3500, 300), lambda i, d: {"input": 16 * MB, "irec": 90000, "swrite": 6 * MB, "swrec": 90000}),
    (3, "join at sales_etl.py:55", 200, lambda i: 210000 if i == skew_at else random.lognormvariate(9.0, 0.2),
     lambda i, d: {"sread": (900 if i == skew_at else 50) * MB, "srec": 400000, "swrite": 20 * MB, "swrec": 300000, "fetch": random.randint(5, 200),
                   "memspill": (3200 if i == skew_at else 0) * MB, "diskspill": (1400 if i == skew_at else 0) * MB, "gc": int(d * (0.18 if i == skew_at else 0.04))}),
    (4, "save at sales_etl.py:61", 200, lambda i: random.lognormvariate(8.2, 0.3),
     lambda i, d: {"sread": 20 * MB, "srec": 300000, "output": 40 * MB, "orec": 300000, "memspill": 180 * MB if i % 9 == 0 else 0, "diskspill": 64 * MB if i % 9 == 0 else 0}, 33),
], t, sql_id=0, desc="Write curated.sales_by_region")
emit({"Event": "org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionEnd", "executionId": 0, "time": t})

# executor 5 lost (memory), replacement added
lost_t = t - 40000
emit({"Event": "SparkListenerExecutorRemoved", "Timestamp": lost_t, "Executor ID": "5",
      "Removed Reason": "Container killed by YARN for exceeding physical memory limits. 14.2 GB of 14 GB physical memory used. Consider boosting spark.executor.memoryOverhead."})
executors[5]["alive"] = False
add_exec(7, lost_t + 25000)

emit({"Event": "org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionStart", "executionId": 1, "description": "count at sales_etl.py:70",
      "details": "org.apache.spark.sql.Dataset.count(Dataset.scala:3613)", "physicalPlanDescription": "AdaptiveSparkPlan isFinalPlan=true\n+- HashAggregate(keys=[], functions=[count(1)])\n   +- Exchange SinglePartition\n      +- FileScan parquet curated.sales_by_region", "sparkPlanInfo": {}, "time": t + 500, "modifiedConfigs": {}})
t = job(2, [(5, "count at sales_etl.py:70", 1200, lambda i: random.gauss(45, 10), lambda i, d: {"input": 180 * 1024, "irec": 900, "swrite": 64, "swrec": 1})], t + 500, sql_id=1, desc="Row count check")
emit({"Event": "org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionEnd", "executionId": 1, "time": t})
idle_end = t + 180000  # executors idle before shutdown
emit({"Event": "SparkListenerApplicationEnd", "Timestamp": idle_end})

dest = Path(__file__).with_name("nightly-sales-etl.eventlog.gz")
with gzip.open(dest, "wt", encoding="utf-8") as f:
    for e in out:
        f.write(json.dumps(e, separators=(",", ":")) + "\n")
print(f"wrote {dest} ({len(out)} events, {dest.stat().st_size // 1024} KB)")
