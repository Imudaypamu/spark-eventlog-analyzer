'use strict';
const path = require('path');
const { test, run, assert } = require('./harness');
const { analyzePath, analyzeText, quantile } = require('../lib/eventlog');

const SAMPLE = path.join(__dirname, '..', 'samples', 'nightly-sales-etl.eventlog.gz');
let r;

test('quantile interpolation', () => {
  assert.strictEqual(quantile([1, 2, 3, 4], 0.5), 2.5);
  assert.strictEqual(quantile([], 0.5), 0);
});

test('parses gzip sample (streaming)', async () => {
  r = await analyzePath(SAMPLE);
  assert.strictEqual(r.app.name, 'nightly-sales-etl');
  assert.strictEqual(r.app.sparkVersion, '3.5.1');
  assert.strictEqual(r.totals.jobs, 3);
  assert.strictEqual(r.totals.stages, 6);
  assert.ok(r.totals.tasks > 1800, 'tasks ' + r.totals.tasks);
  assert.strictEqual(r.totals.failedTasks, 1);
  assert.strictEqual(r.parse.badLines, 0);
});

test('stage metrics and skew', () => {
  const s3 = r.stages.find((s) => s.id === 3);
  assert.ok(s3.skew > 10, 'skew ' + s3.skew);
  assert.ok(s3.diskSpill >= 1400 * 1024 * 1024);
  assert.ok(s3.histogram.counts.reduce((a, b) => a + b, 0) === s3.tasks - s3.failed);
});

test('executors, SQL and series', () => {
  assert.strictEqual(r.executors.filter((x) => x.id !== 'driver').length, 7);
  assert.ok(r.executors.find((x) => x.id === '5').removeReason.includes('memory'));
  assert.strictEqual(r.sql.length, 2);
  assert.deepStrictEqual(r.sql[0].jobs, [1]);
  assert.strictEqual(r.series.x.length, r.series.running.length);
  assert.ok(Math.max(...r.series.running) > 0);
});

test('insights cover skew, spill, lost executor, failures, tiny tasks, utilisation', () => {
  const titles = r.insights.map((i) => i.title).join(' | ');
  for (const re of [/Data skew in stage 3/, /spilled/, /executor\(s\) lost/, /failed task/, /tiny tasks/, /Java serializer/]) assert.ok(re.test(titles), re + ' in ' + titles);
  assert.ok(r.score < 80);
});

test('handles empty / junk input', () => {
  const x = analyzeText('not json\n{"Event":"SparkListenerLogStart","Spark Version":"3.4.0"}\n{bad');
  assert.strictEqual(x.app.sparkVersion, '3.4.0');
  assert.strictEqual(x.parse.badLines, 1);
  assert.strictEqual(x.totals.tasks, 0);
});

run();
