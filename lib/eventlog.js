'use strict';
/**
 * Spark event log analyzer (pure Node, streaming).
 * Reads Spark History Server event logs (JSON lines, optionally .gz, or eventlog_v2_* rolling
 * directories) and produces application, job, stage, executor, SQL and config analytics
 * plus tuning insights.
 */
const fs = require('fs');
const path = require('path');
const zlib = require('zlib');
const readline = require('readline');

function quantile(sorted, q) {
  if (!sorted.length) return 0;
  const pos = (sorted.length - 1) * q; const lo = Math.floor(pos); const hi = Math.ceil(pos);
  return sorted[lo] + (sorted[hi] - sorted[lo]) * (pos - lo);
}
function props(obj) {
  if (!obj) return {};
  if (Array.isArray(obj)) { const o = {}; obj.forEach((p) => { if (Array.isArray(p)) o[p[0]] = p[1]; }); return o; }
  return obj;
}

class EventLogAnalyzer {
  constructor() {
    this.app = { name: null, id: null, user: null, start: null, end: null, sparkVersion: null };
    this.sparkProps = {}; this.jvm = {}; this.system = {};
    this.executors = new Map(); this.jobs = new Map(); this.stages = new Map(); this.sql = new Map();
    this.taskIntervals = []; this.failReasons = new Map(); this.lines = 0; this.badLines = 0; this.events = {};
    this.driverMemory = null; this.firstTs = Infinity; this.lastTs = 0;
  }

  ts(t) { if (typeof t === 'number' && t > 0) { if (t < this.firstTs) this.firstTs = t; if (t > this.lastTs) this.lastTs = t; } }

  executor(id) {
    let e = this.executors.get(id);
    if (!e) { e = { id, host: null, cores: 0, addTime: null, removeTime: null, removeReason: null, tasks: 0, failed: 0, runTime: 0, cpuTime: 0, gcTime: 0, inputBytes: 0, shuffleRead: 0, shuffleWrite: 0, spill: 0, duration: 0 }; this.executors.set(id, e); }
    return e;
  }
  stage(id, attempt) {
    const key = id + '.' + (attempt || 0);
    let s = this.stages.get(key);
    if (!s) {
      s = { key, id, attempt: attempt || 0, name: '', numTasks: 0, submit: null, complete: null, failure: null, jobId: null, details: '',
        durations: [], shuffleReadPerTask: [], inputPerTask: [], tasks: 0, failed: 0, killed: 0, speculative: 0,
        runTime: 0, cpuTime: 0, gcTime: 0, deserTime: 0, resultSize: 0, inputBytes: 0, inputRecords: 0, outputBytes: 0, outputRecords: 0,
        shuffleRead: 0, shuffleReadRecords: 0, fetchWait: 0, shuffleWrite: 0, shuffleWriteRecords: 0, memSpill: 0, diskSpill: 0, peakMem: 0, firstLaunch: Infinity, lastFinish: 0 };
      this.stages.set(key, s);
    }
    return s;
  }

  feed(line) {
    this.lines++;
    if (!line || line.charCodeAt(0) !== 123) return;
    let e;
    try { e = JSON.parse(line); } catch (_) { this.badLines++; return; }
    const ev = e.Event;
    this.events[ev] = (this.events[ev] || 0) + 1;
    switch (ev) {
      case 'SparkListenerLogStart': this.app.sparkVersion = e['Spark Version']; break;
      case 'SparkListenerApplicationStart':
        this.app.name = e['App Name']; this.app.id = e['App ID'] || this.app.id; this.app.user = e.User; this.app.start = e.Timestamp; this.app.attempt = e['App Attempt ID'] || null; this.ts(e.Timestamp); break;
      case 'SparkListenerApplicationEnd': this.app.end = e.Timestamp; this.ts(e.Timestamp); break;
      case 'SparkListenerEnvironmentUpdate':
        this.sparkProps = props(e['Spark Properties']); this.jvm = props(e['JVM Information']); this.system = props(e['System Properties']); break;
      case 'SparkListenerBlockManagerAdded':
        if (e['Block Manager ID'] && e['Block Manager ID']['Executor ID'] === 'driver') this.driverMemory = e['Maximum Memory']; break;
      case 'SparkListenerExecutorAdded': {
        const x = this.executor(e['Executor ID']); const info = e['Executor Info'] || {};
        x.host = info.Host; x.cores = info['Total Cores'] || 0; x.addTime = e.Timestamp; this.ts(e.Timestamp); break;
      }
      case 'SparkListenerExecutorRemoved': {
        const x = this.executor(e['Executor ID']); x.removeTime = e.Timestamp; x.removeReason = e['Removed Reason']; this.ts(e.Timestamp); break;
      }
      case 'SparkListenerJobStart': {
        const p = props(e.Properties);
        this.jobs.set(e['Job ID'], { id: e['Job ID'], submit: e['Submission Time'], complete: null, stageIds: e['Stage IDs'] || [], result: 'Running',
          sqlId: p['spark.sql.execution.id'] !== undefined ? +p['spark.sql.execution.id'] : null, description: p['spark.job.description'] || null, group: p['spark.jobGroup.id'] || null,
          callSite: (e['Stage Infos'] || []).map((s) => s['Stage Name']).pop() || null });
        (e['Stage Infos'] || []).forEach((si) => { const s = this.stage(si['Stage ID'], si['Stage Attempt ID']); s.jobId = e['Job ID']; if (!s.name) s.name = si['Stage Name']; if (!s.numTasks) s.numTasks = si['Number of Tasks']; });
        this.ts(e['Submission Time']); break;
      }
      case 'SparkListenerJobEnd': {
        const j = this.jobs.get(e['Job ID']); if (!j) break;
        j.complete = e['Completion Time']; const r = e['Job Result'] || {}; j.result = r.Result || 'Unknown';
        if (r.Exception) j.error = r.Exception.Message; this.ts(e['Completion Time']); break;
      }
      case 'SparkListenerStageSubmitted': {
        const si = e['Stage Info'] || {}; const s = this.stage(si['Stage ID'], si['Stage Attempt ID']);
        s.name = si['Stage Name'] || s.name; s.numTasks = si['Number of Tasks'] || s.numTasks; s.submit = si['Submission Time'] || s.submit; s.details = si.Details || s.details; break;
      }
      case 'SparkListenerStageCompleted': {
        const si = e['Stage Info'] || {}; const s = this.stage(si['Stage ID'], si['Stage Attempt ID']);
        s.submit = si['Submission Time'] || s.submit; s.complete = si['Completion Time']; s.failure = si['Failure Reason'] || null; s.name = si['Stage Name'] || s.name; s.numTasks = si['Number of Tasks'] || s.numTasks;
        (si.Accumulables || []).forEach((a) => { if (a.Name === 'internal.metrics.peakExecutionMemory' && a.Value) s.peakMem = Math.max(s.peakMem, +a.Value); });
        this.ts(si['Completion Time']); break;
      }
      case 'SparkListenerTaskEnd': this.taskEnd(e); break;
      case 'org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionStart':
        this.sql.set(e.executionId, { id: e.executionId, description: e.description, details: (e.details || '').split('\n').slice(0, 6).join('\n'), plan: e.physicalPlanDescription || '', start: e.time, end: null, jobs: [] }); this.ts(e.time); break;
      case 'org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionEnd': {
        const q = this.sql.get(e.executionId); if (q) { q.end = e.time; if (e.errorMessage) q.error = e.errorMessage; } this.ts(e.time); break;
      }
      default: break;
    }
  }

  taskEnd(e) {
    const info = e['Task Info'] || {}; const m = e['Task Metrics'] || {}; const reason = e['Task End Reason'] || {};
    const s = this.stage(e['Stage ID'], e['Stage Attempt ID']);
    const launch = info['Launch Time']; const finish = info['Finish Time'];
    const dur = finish && launch ? finish - launch : 0;
    s.tasks++;
    if (launch < s.firstLaunch) s.firstLaunch = launch; if (finish > s.lastFinish) s.lastFinish = finish;
    const failed = info.Failed || (reason.Reason && reason.Reason !== 'Success');
    if (info.Killed) s.killed++;
    if (info.Speculative) s.speculative++;
    const ex = this.executor(info['Executor ID']); if (!ex.host) ex.host = info.Host;
    ex.tasks++;
    if (failed && !info.Killed) {
      s.failed++; ex.failed++;
      const r = reason['Class Name'] ? `${reason.Reason}: ${reason['Class Name']}` : (reason.Reason || 'Failed');
      const desc = (reason.Description || reason['Loss Reason'] || reason.Message || '').toString().split('\n')[0].slice(0, 200);
      const k = r + (desc ? ' — ' + desc : '');
      this.failReasons.set(k, (this.failReasons.get(k) || 0) + 1);
    }
    if (launch && finish) this.taskIntervals.push(launch, finish);
    this.ts(launch); this.ts(finish);
    if (!failed) s.durations.push(dur);
    const sr = m['Shuffle Read Metrics'] || {}; const sw = m['Shuffle Write Metrics'] || {}; const im = m['Input Metrics'] || {}; const om = m['Output Metrics'] || {};
    const shuffleRead = (sr['Remote Bytes Read'] || 0) + (sr['Local Bytes Read'] || 0);
    s.runTime += m['Executor Run Time'] || 0; s.cpuTime += (m['Executor CPU Time'] || 0) / 1e6; s.gcTime += m['JVM GC Time'] || 0; s.deserTime += m['Executor Deserialize Time'] || 0;
    s.resultSize += m['Result Size'] || 0; s.memSpill += m['Memory Bytes Spilled'] || 0; s.diskSpill += m['Disk Bytes Spilled'] || 0;
    s.inputBytes += im['Bytes Read'] || 0; s.inputRecords += im['Records Read'] || 0; s.outputBytes += om['Bytes Written'] || 0; s.outputRecords += om['Records Written'] || 0;
    s.shuffleRead += shuffleRead; s.shuffleReadRecords += sr['Total Records Read'] || 0; s.fetchWait += sr['Fetch Wait Time'] || 0;
    s.shuffleWrite += sw['Shuffle Bytes Written'] || 0; s.shuffleWriteRecords += sw['Shuffle Records Written'] || 0;
    if (!failed) { s.shuffleReadPerTask.push(shuffleRead); s.inputPerTask.push(im['Bytes Read'] || 0); }
    ex.runTime += m['Executor Run Time'] || 0; ex.cpuTime += (m['Executor CPU Time'] || 0) / 1e6; ex.gcTime += m['JVM GC Time'] || 0; ex.inputBytes += im['Bytes Read'] || 0;
    ex.shuffleRead += shuffleRead; ex.shuffleWrite += sw['Shuffle Bytes Written'] || 0; ex.spill += m['Disk Bytes Spilled'] || 0; ex.duration += dur;
  }

  finish() {
    const start = this.app.start || (isFinite(this.firstTs) ? this.firstTs : 0);
    const end = this.app.end || this.lastTs || start;
    const duration = Math.max(0, end - start);
    const stages = [...this.stages.values()].map((s) => {
      const d = Float64Array.from(s.durations).sort();
      const sr = Float64Array.from(s.shuffleReadPerTask).sort();
      const ip = Float64Array.from(s.inputPerTask).sort();
      const sub = s.submit || (isFinite(s.firstLaunch) ? s.firstLaunch : null); const comp = s.complete || s.lastFinish || null;
      const median = quantile(d, 0.5); const max = d.length ? d[d.length - 1] : 0;
      const dataMed = quantile(sr.length && sr[sr.length - 1] > 0 ? sr : ip, 0.5); const dataMax = (sr.length && sr[sr.length - 1] > 0 ? sr : ip);
      const histogram = buildHistogram(d, 24);
      return {
        key: s.key, id: s.id, attempt: s.attempt, name: shortName(s.name), fullName: s.name, jobId: s.jobId, numTasks: s.numTasks || s.tasks, tasks: s.tasks, failed: s.failed, killed: s.killed, speculative: s.speculative,
        submit: sub, complete: comp, duration: sub && comp ? comp - sub : 0, status: s.failure ? 'failed' : (comp ? 'complete' : 'running'), failure: s.failure ? s.failure.split('\n')[0].slice(0, 300) : null,
        runTime: s.runTime, cpuTime: s.cpuTime, gcTime: s.gcTime, gcRatio: s.runTime ? s.gcTime / s.runTime : 0, resultSize: s.resultSize,
        inputBytes: s.inputBytes, inputRecords: s.inputRecords, outputBytes: s.outputBytes, outputRecords: s.outputRecords,
        shuffleRead: s.shuffleRead, shuffleReadRecords: s.shuffleReadRecords, fetchWait: s.fetchWait, shuffleWrite: s.shuffleWrite, shuffleWriteRecords: s.shuffleWriteRecords,
        memSpill: s.memSpill, diskSpill: s.diskSpill, peakMem: s.peakMem,
        p25: quantile(d, 0.25), median, p75: quantile(d, 0.75), p95: quantile(d, 0.95), max, min: d.length ? d[0] : 0,
        skew: median > 0 ? max / median : 0, dataSkew: dataMed > 0 && dataMax.length ? dataMax[dataMax.length - 1] / dataMed : 0, histogram, details: (s.details || '').split('\n').slice(0, 8).join('\n')
      };
    }).sort((a, b) => a.id - b.id || a.attempt - b.attempt);

    const jobs = [...this.jobs.values()].map((j) => ({ ...j, duration: j.complete && j.submit ? j.complete - j.submit : 0, status: /Succeeded/.test(j.result) ? 'good' : /Failed/.test(j.result) ? 'critical' : 'info' })).sort((a, b) => a.id - b.id);
    jobs.forEach((j) => { if (j.sqlId !== null && this.sql.has(j.sqlId)) this.sql.get(j.sqlId).jobs.push(j.id); });
    const executors = [...this.executors.values()].filter((x) => x.id !== 'driver' || x.tasks).map((x) => {
      const alive = Math.max(0, (x.removeTime || end) - (x.addTime || start));
      return { ...x, alive, utilization: x.cores && alive ? x.duration / (x.cores * alive) : null, gcRatio: x.runTime ? x.gcTime / x.runTime : 0 };
    }).sort((a, b) => (a.id === 'driver' ? -1 : b.id === 'driver' ? 1 : (+a.id) - (+b.id)));
    const sql = [...this.sql.values()].map((q) => ({ ...q, duration: q.end && q.start ? q.end - q.start : 0 })).sort((a, b) => a.id - b.id);

    // time series: active executors + running tasks
    const buckets = 120; const step = Math.max(1, duration / buckets);
    const running = new Float64Array(buckets + 1);
    for (let i = 0; i < this.taskIntervals.length; i += 2) {
      const a = Math.max(0, (this.taskIntervals[i] - start) / step); const b = Math.min(buckets, (this.taskIntervals[i + 1] - start) / step);
      for (let k = Math.floor(a); k <= Math.min(buckets, Math.floor(b)); k++) {
        const lo = Math.max(a, k); const hi = Math.min(b, k + 1); if (hi > lo) running[k] += hi - lo;
      }
    }
    const coresSeries = []; const execSeries = []; const runSeries = []; const xs = [];
    for (let k = 0; k <= buckets; k++) {
      const t = start + k * step; xs.push(k * step);
      let cores = 0; let n = 0;
      executors.forEach((x) => { if (x.id === 'driver') return; if ((x.addTime || start) <= t && (!x.removeTime || x.removeTime > t)) { cores += x.cores; n++; } });
      coresSeries.push(cores); execSeries.push(n); runSeries.push(+running[k].toFixed(2));
    }

    const execOnly = executors.filter((x) => x.id !== 'driver');
    const totalCoreTime = execOnly.reduce((a, x) => a + x.cores * x.alive, 0);
    const totalTaskTime = execOnly.reduce((a, x) => a + x.duration, 0);
    const sum = (k) => stages.reduce((a, s) => a + (s[k] || 0), 0);
    const totals = {
      duration, jobs: jobs.length, failedJobs: jobs.filter((j) => j.status === 'critical').length, stages: stages.length,
      failedStages: stages.filter((s) => s.status === 'failed').length, retriedStages: stages.filter((s) => s.attempt > 0).length,
      tasks: sum('tasks'), failedTasks: sum('failed'), killedTasks: sum('killed'),
      executors: execOnly.length, maxCores: Math.max(0, ...coresSeries), maxExecutors: Math.max(0, ...execSeries),
      inputBytes: sum('inputBytes'), outputBytes: sum('outputBytes'), shuffleRead: sum('shuffleRead'), shuffleWrite: sum('shuffleWrite'),
      memSpill: sum('memSpill'), diskSpill: sum('diskSpill'), runTime: sum('runTime'), gcTime: sum('gcTime'), cpuTime: sum('cpuTime'), resultSize: sum('resultSize'),
      utilization: totalCoreTime ? Math.min(1, totalTaskTime / totalCoreTime) : null, taskTime: totalTaskTime, coreTime: totalCoreTime
    };
    totals.gcRatio = totals.runTime ? totals.gcTime / totals.runTime : 0;
    const result = {
      app: { ...this.app, start, end, duration }, totals, stages, jobs, executors, sql,
      series: { x: xs, cores: coresSeries, executors: execSeries, running: runSeries },
      sparkProps: this.sparkProps, jvm: this.jvm,
      failReasons: [...this.failReasons.entries()].map(([reason, count]) => ({ reason, count })).sort((a, b) => b.count - a.count),
      parse: { lines: this.lines, badLines: this.badLines, events: this.events }
    };
    result.insights = insights(result);
    result.score = Math.max(0, 100 - result.insights.reduce((a, i) => a + ({ critical: 20, serious: 10, warning: 5, info: 1 }[i.severity] || 0), 0));
    return result;
  }
}

function shortName(n) { return String(n || '').replace(/^(\w+) at (.+)$/, '$1 · $2').replace(/NativeMethodAccessorImpl\.java:0/, 'driver').slice(0, 80); }
function buildHistogram(sorted, bins) {
  if (!sorted.length) return { edges: [], counts: [] };
  const lo = sorted[0]; const hi = sorted[sorted.length - 1]; const w = (hi - lo) / bins || 1;
  const counts = new Array(bins).fill(0);
  for (const v of sorted) counts[Math.min(bins - 1, Math.floor((v - lo) / w))]++;
  return { edges: counts.map((_, i) => lo + i * w), width: w, counts };
}
const fmtBytes = (b) => { const u = ['B', 'KB', 'MB', 'GB', 'TB']; let i = 0; while (b >= 1024 && i < u.length - 1) { b /= 1024; i++; } return b.toFixed(i ? 1 : 0) + ' ' + u[i]; };
const fmtMs = (ms) => ms < 1000 ? Math.round(ms) + ' ms' : ms < 60000 ? (ms / 1000).toFixed(1) + ' s' : Math.floor(ms / 60000) + 'm ' + Math.round((ms % 60000) / 1000) + 's';

function insights(r) {
  const out = []; const t = r.totals; const P = r.sparkProps;
  const add = (severity, category, title, detail, fix, ref) => out.push({ severity, category, title, detail, fix, ref: ref || null });
  if (t.failedJobs) add('critical', 'Reliability', `${t.failedJobs} job(s) failed`, r.jobs.filter((j) => j.status === 'critical').map((j) => `Job ${j.id}: ${j.error ? j.error.split('\n')[0].slice(0, 160) : j.result}`).join(' · '), 'Open the failed stage below and check the task failure reasons.');
  if (t.failedStages) add('critical', 'Reliability', `${t.failedStages} stage(s) failed`, r.stages.filter((s) => s.status === 'failed').map((s) => `Stage ${s.id}.${s.attempt}: ${s.failure}`).slice(0, 3).join(' · '), 'FetchFailed usually means a lost executor or shuffle files; OOM means the partition is too large.');
  if (t.retriedStages) add('warning', 'Reliability', `${t.retriedStages} stage retry attempt(s)`, 'Stages were re-submitted, typically after FetchFailedException from lost executors or spot interruptions.', 'Use on-demand core nodes for shuffle-heavy stages, enable external shuffle service / decommissioning.');
  if (t.failedTasks) add(t.failedTasks > 10 ? 'serious' : 'warning', 'Reliability', `${t.failedTasks} failed task attempt(s)`, r.failReasons.slice(0, 3).map((f) => `${f.count}× ${f.reason}`).join(' · '), 'Look for OOM (raise executor memory or partitions) and executor loss (spot/YARN preemption).');
  const lost = r.executors.filter((x) => x.removeReason && /lost|killed|exit code|OOM|exceeding|preempt|heartbeat/i.test(x.removeReason));
  if (lost.length) add('serious', 'Reliability', `${lost.length} executor(s) lost`, lost.slice(0, 3).map((x) => `Executor ${x.id}: ${String(x.removeReason).split('\n')[0].slice(0, 140)}`).join(' · '), 'Exit code 137/143 or "exceeding memory limits" → increase spark.executor.memoryOverhead or reduce partition size.');

  r.stages.filter((s) => s.skew >= 4 && s.max >= 10000 && s.tasks >= 4).sort((a, b) => b.max - a.max).slice(0, 5).forEach((s) =>
    add(s.skew >= 10 ? 'serious' : 'warning', 'Performance', `Data skew in stage ${s.id} (${s.skew.toFixed(1)}× median)`, `Slowest task ${fmtMs(s.max)} vs median ${fmtMs(s.median)} across ${s.tasks} tasks${s.dataSkew > 3 ? `; largest task reads ${s.dataSkew.toFixed(1)}× the median data` : ''}. ${s.name}`,
      'Enable AQE skew join (spark.sql.adaptive.skewJoin.enabled), salt hot keys, or broadcast the smaller side.', s.key));
  r.stages.filter((s) => s.diskSpill > 0).sort((a, b) => b.diskSpill - a.diskSpill).slice(0, 4).forEach((s) =>
    add(s.diskSpill > 1024 ** 3 ? 'serious' : 'warning', 'Performance', `Stage ${s.id} spilled ${fmtBytes(s.diskSpill)} to disk`, `Memory spill ${fmtBytes(s.memSpill)}. Spilling means partitions did not fit in execution memory. ${s.name}`, 'Increase spark.sql.shuffle.partitions (smaller partitions) or executor memory; check for skew.', s.key));
  r.stages.filter((s) => s.gcRatio >= 0.1 && s.runTime > 60000).sort((a, b) => b.gcRatio - a.gcRatio).slice(0, 3).forEach((s) =>
    add(s.gcRatio >= 0.2 ? 'serious' : 'warning', 'Performance', `High GC in stage ${s.id} (${(s.gcRatio * 100).toFixed(0)}% of run time)`, s.name, 'Use fewer cores per executor or more memory, prefer built-in functions over UDFs, avoid caching huge objects.', s.key));
  r.stages.filter((s) => s.tasks >= 1000 && s.median > 0 && s.median < 100).slice(0, 3).forEach((s) =>
    add('warning', 'Performance', `Stage ${s.id}: ${s.tasks} tiny tasks (median ${fmtMs(s.median)})`, 'Scheduling overhead dominates when tasks finish in milliseconds.', 'Lower spark.sql.shuffle.partitions, enable AQE partition coalescing, or compact small input files.', s.key));
  if (t.maxCores) r.stages.filter((s) => s.tasks > 0 && s.tasks < t.maxCores / 2 && s.duration > 120000).slice(0, 3).forEach((s) =>
    add('warning', 'Performance', `Stage ${s.id} under-parallelised (${s.tasks} tasks on ${t.maxCores} cores)`, `${s.name} ran ${fmtMs(s.duration)} using a fraction of the cluster.`, 'Repartition before the expensive step or increase input splits.', s.key));
  if (t.utilization !== null && t.utilization < 0.4 && t.duration > 5 * 60000) add('warning', 'Cost', `Low cluster utilisation (${(t.utilization * 100).toFixed(0)}%)`, `Tasks used ${fmtMs(t.taskTime)} of ${fmtMs(t.coreTime)} available core time. You are paying for idle executors.`, 'Enable dynamic allocation, reduce executor count, or right-size the Glue DPUs / EMR fleet.');
  if (t.resultSize > 200 * 1024 ** 2) add('warning', 'Reliability', `${fmtBytes(t.resultSize)} returned to the driver`, 'Large task results usually come from collect()/toPandas().', 'Write results to storage instead of collecting, or raise spark.driver.maxResultSize knowingly.');
  if (P['spark.sql.adaptive.enabled'] === 'false') add('info', 'Config', 'Adaptive Query Execution is disabled', 'spark.sql.adaptive.enabled=false', 'Enable AQE (default since Spark 3.2) for runtime partition coalescing, join switching and skew handling.');
  if (!P['spark.serializer'] || !/Kryo/.test(P['spark.serializer'])) add('info', 'Config', 'Java serializer in use', `spark.serializer=${P['spark.serializer'] || 'default (Java)'}`, 'Set spark.serializer=org.apache.spark.serializer.KryoSerializer for RDD/cached data.');
  if ((P['spark.sql.shuffle.partitions'] || '200') === '200' && t.shuffleRead > 50 * 1024 ** 3) add('info', 'Config', 'Default 200 shuffle partitions for a large shuffle', `Total shuffle read ${fmtBytes(t.shuffleRead)} ≈ ${fmtBytes(t.shuffleRead / 200)} per partition.`, 'Target ~128–256 MB per partition, or let AQE coalesce from a higher number.');
  const stragglers = r.stages.filter((s) => s.skew >= 4 && s.max >= 30000).length;
  if (stragglers && P['spark.speculation'] !== 'true') add('info', 'Config', 'Speculation disabled with straggler tasks', `${stragglers} stage(s) have long tail tasks.`, 'Consider spark.speculation=true for non-skew stragglers (slow nodes).');
  return out;
}

/** Open a file or rolling eventlog_v2 directory and analyze it. */
async function analyzePath(p, onProgress) {
  const st = fs.statSync(p);
  let files = [p];
  if (st.isDirectory()) {
    files = fs.readdirSync(p).filter((f) => /^events_\d+/.test(f) || /\.(json|inprogress|gz)$/.test(f)).sort((a, b) => (+(a.match(/events_(\d+)/) || [0, 0])[1]) - (+(b.match(/events_(\d+)/) || [0, 0])[1])).map((f) => path.join(p, f));
    if (!files.length) throw new Error('No event log files found in directory');
  }
  const total = files.reduce((a, f) => a + fs.statSync(f).size, 0);
  const an = new EventLogAnalyzer(); let read = 0;
  for (const f of files) {
    if (/\.(lz4|lzf|snappy|zstd)$/i.test(f)) throw new Error(`Compressed event logs (${path.extname(f)}) are not supported. Decompress first or set spark.eventLog.compress=false. Gzip (.gz) works.`);
    let stream = fs.createReadStream(f);
    stream.on('data', (c) => { read += c.length; if (onProgress) onProgress(read, total); });
    if (/\.gz$/i.test(f)) stream = stream.pipe(zlib.createGunzip());
    const rl = readline.createInterface({ input: stream, crlfDelay: Infinity });
    for await (const line of rl) an.feed(line);
  }
  const res = an.finish();
  res.source = { path: p, files: files.length, bytes: total };
  return res;
}

function analyzeText(text) { const an = new EventLogAnalyzer(); text.split(/\r?\n/).forEach((l) => an.feed(l)); return an.finish(); }

module.exports = { EventLogAnalyzer, analyzePath, analyzeText, quantile };
