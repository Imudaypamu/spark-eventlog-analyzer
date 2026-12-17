/* Spark Event Log Analyzer dashboard */
(function () {
  const { h, clear, fmt, post, on, badge, hero, btn, kpis, card, empty, tabs, table } = UI;
  const app = document.getElementById('app');
  let R = null;

  on('result', (r) => { R = r; render(); });

  const statusOf = (s) => s === 'failed' ? 'critical' : s === 'complete' ? 'good' : 'info';
  const NOTABLE = /^(spark\.(executor|driver)\.(memory|cores|memoryOverhead|instances)|spark\.sql\.(adaptive|shuffle\.partitions|autoBroadcastJoinThreshold|files\.maxPartitionBytes)|spark\.dynamicAllocation|spark\.serializer|spark\.speculation|spark\.default\.parallelism)/;

  function render() {
    clear(app);
    const a = R.app; const t = R.totals;
    app.appendChild(hero({
      icon: '🔥', title: a.name || 'Spark application', subtitle: `${a.id || ''}${a.user ? ' · user ' + a.user : ''}${a.start ? ' · started ' + fmt.date(a.start) : ''}`,
      meta: [`Spark ${a.sparkVersion || '?'}`, `Duration ${fmt.ms(a.duration)}`, `${fmt.num(R.parse.lines)} events`, R.source ? fmt.bytes(R.source.bytes) : null].filter(Boolean),
      actions: [btn('⤓ Summary JSON', () => post('exportJson')), btn('⤓ Export report', exportReport, { kind: 'primary' })]
    }));
    app.appendChild(kpis([
      { label: 'Health score', value: R.score + '/100', status: R.score >= 90 ? 'good' : R.score >= 70 ? 'warning' : R.score >= 50 ? 'serious' : 'critical', foot: `${R.insights.filter((i) => i.severity !== 'info').length} issues to review` },
      { label: 'Wall-clock time', value: fmt.ms(t.duration), foot: `${t.jobs} jobs · ${t.stages} stages` },
      { label: 'Tasks', value: fmt.compact(t.tasks), status: t.failedTasks ? 'warning' : '', foot: `${t.failedTasks} failed · ${t.killedTasks} killed` },
      { label: 'Executors', value: fmt.num(t.executors), foot: `peak ${t.maxCores} cores` },
      { label: 'Cluster utilisation', value: t.utilization === null ? '–' : fmt.pct(t.utilization, 0), status: t.utilization !== null && t.utilization < 0.4 ? 'warning' : 'good', foot: 'task time ÷ core time' },
      { label: 'Input → Output', value: fmt.bytes(t.inputBytes), foot: `wrote ${fmt.bytes(t.outputBytes)}` },
      { label: 'Shuffle', value: fmt.bytes(t.shuffleRead), foot: `write ${fmt.bytes(t.shuffleWrite)}` },
      { label: 'Disk spill', value: fmt.bytes(t.diskSpill), status: t.diskSpill ? 'serious' : 'good', foot: `GC ${fmt.pct(t.gcRatio, 1)} of run time` }
    ]));
    const host = h('div'); app.appendChild(host);
    tabs(host, [
      { id: 'overview', label: 'Overview', render: overview },
      { id: 'insights', label: 'Insights', count: R.insights.length, render: (el) => el.appendChild(h('div', { class: 'card mt-16' }, h('div', { class: 'card-body' }, insightsList()))) },
      { id: 'stages', label: 'Stages', count: R.stages.length, render: stagesTab },
      { id: 'jobs', label: 'Jobs', count: R.jobs.length, render: jobsTab },
      { id: 'executors', label: 'Executors', count: R.executors.length, render: executorsTab },
      { id: 'sql', label: 'SQL', count: R.sql.length, render: sqlTab },
      { id: 'config', label: 'Configuration', count: Object.keys(R.sparkProps).length, render: configTab }
    ], { key: 'main' });
  }

  function insightsList(limit) {
    return UI.findingsList(R.insights.map((i) => ({ ...i, code: i.category })), { limit, emptyTitle: 'No tuning issues found', emptyText: 'This application looks healthy.', onClick: (f) => { if (f.ref) UI.toast('Stage ' + f.ref + ' — see the Stages tab'); } });
  }

  function overview(el) {
    const grid = h('div', { class: 'grid' }); el.appendChild(grid);
    const t0 = R.app.start;
    const jobItems = R.jobs.filter((j) => j.submit).map((j) => ({ lane: `Job ${j.id}`, start: j.submit - t0, end: (j.complete || R.app.end) - t0, status: j.status, label: j.description || j.callSite || `Job ${j.id}`, extra: [{ k: 'Stages', v: j.stageIds.join(', ') }] }));
    const stageItems = R.stages.filter((s) => s.submit).map((s) => ({ lane: `Stage ${s.id}${s.attempt ? '.' + s.attempt : ''}`, start: s.submit - t0, end: (s.complete || R.app.end) - t0, color: s.status === 'failed' ? 'var(--critical)' : s.skew >= 4 && s.max > 10000 ? 'var(--s2)' : 'var(--s1)', label: s.name,
      extra: [{ k: 'Tasks', v: fmt.num(s.tasks) }, { k: 'Median task', v: fmt.ms(s.median) }, { k: 'Max task', v: fmt.ms(s.max) }] }));
    grid.appendChild(card('Stage timeline', [Charts.legend([{ label: 'Stage', color: 'var(--s1)' }, { label: 'Skewed stage', color: 'var(--s2)' }, { label: 'Failed', color: 'var(--critical)' }]), Charts.timeline(stageItems, { start: 0, end: R.app.duration, labelWidth: 90 })], { span: 12, hint: 'hover a bar for task stats' }));
    grid.appendChild(card('Running tasks vs available cores', Charts.line({ x: R.series.x, series: [{ name: 'Available cores', values: R.series.cores, color: 'var(--s3)' }, { name: 'Running tasks (avg)', values: R.series.running, color: 'var(--s1)' }] }, { xfmt: (v) => fmt.ms(v), fmt: (v) => fmt.num(v, 0), height: 230 }), { span: 7, hint: 'gap between lines = idle capacity' }));
    grid.appendChild(card('Job timeline', Charts.timeline(jobItems, { start: 0, end: R.app.duration, labelWidth: 70 }), { span: 5 }));
    const top = [...R.stages].sort((a, b) => b.duration - a.duration).slice(0, 10).map((s) => ({ label: `${s.id} · ${s.name}`, value: s.duration, color: s.status === 'failed' ? 'var(--critical)' : 'var(--s1)' }));
    grid.appendChild(card('Slowest stages', Charts.hbars(top, { fmt: fmt.ms, labelWidth: '58%', valueLabel: 'Duration' }), { span: 6 }));
    const io = [...R.stages].sort((a, b) => a.id - b.id);
    grid.appendChild(card('Data volume per stage', Charts.columns({ categories: io.map((s) => 'Stage ' + s.id), series: [
      { name: 'Input', values: io.map((s) => s.inputBytes), color: 'var(--s1)' }, { name: 'Shuffle read', values: io.map((s) => s.shuffleRead), color: 'var(--s2)' },
      { name: 'Shuffle write', values: io.map((s) => s.shuffleWrite), color: 'var(--s3)' }, { name: 'Output', values: io.map((s) => s.outputBytes), color: 'var(--s7)' }] }, { fmt: fmt.bytes, height: 240, stacked: true }), { span: 6 }));
    grid.appendChild(card('Top insights', insightsList(6), { span: 12 }));
  }

  function stageDetail(s) {
    const box = h('div');
    box.appendChild(h('div', { class: 'row wrap' }, h('b', null, `Stage ${s.id}.${s.attempt}`), badge(statusOf(s.status), s.status), h('span', { class: 'muted' }, s.fullName)));
    if (s.failure) box.appendChild(h('div', { class: 'callout critical' }, s.failure));
    const grid = h('div', { class: 'grid' });
    const hist = s.histogram;
    grid.appendChild(card('Task duration distribution', hist.counts.length ? Charts.columns({ categories: hist.edges.map((e) => fmt.ms(e)), series: [{ name: 'Tasks', values: hist.counts, color: 'var(--s1)' }] }, { height: 200, fmt: fmt.num }) : empty('∅', 'No tasks', ''), { span: 7 }));
    const q = [['Min', s.min], ['25th pct', s.p25], ['Median', s.median], ['75th pct', s.p75], ['95th pct', s.p95], ['Max', s.max]];
    const kv = h('div', { class: 'kv' });
    q.forEach(([k, v]) => { kv.appendChild(h('div', { class: 'k' }, k)); kv.appendChild(h('div', { class: 'v num' }, fmt.ms(v))); });
    [['Skew (max ÷ median)', s.skew ? s.skew.toFixed(1) + '×' : '–'], ['Data skew', s.dataSkew ? s.dataSkew.toFixed(1) + '×' : '–'], ['GC ratio', fmt.pct(s.gcRatio)], ['Fetch wait', fmt.ms(s.fetchWait)], ['Peak exec memory', fmt.bytes(s.peakMem)], ['Result size', fmt.bytes(s.resultSize)]]
      .forEach(([k, v]) => { kv.appendChild(h('div', { class: 'k' }, k)); kv.appendChild(h('div', { class: 'v num' }, v)); });
    grid.appendChild(card('Task metrics', kv, { span: 5 }));
    if (s.details) grid.appendChild(card('Call site', h('pre', { class: 'code' }, s.details), { span: 12 }));
    box.appendChild(grid);
    return box;
  }

  function stagesTab(el) {
    const detail = h('div', { class: 'mt-16' });
    el.appendChild(h('div', { class: 'card mt-16' }, h('div', { class: 'card-body flush' }, table(R.stages, [
      { key: 'id', label: 'Stage', num: true, render: (r) => `${r.id}${r.attempt ? '.' + r.attempt : ''}` },
      { key: 'name', label: 'Name', render: (r) => h('div', null, h('div', { class: 'ellipsis', style: { maxWidth: '320px', fontWeight: 600 }, title: r.fullName }, r.name), r.failure ? badge('critical', 'failed') : null) },
      { key: 'duration', label: 'Duration', num: true, fmt: fmt.ms, bar: { color: 'var(--s1)' } },
      { key: 'tasks', label: 'Tasks', num: true, fmt: (v, r) => fmt.num(v) + (r.failed ? ` (${r.failed}✕)` : '') },
      { key: 'median', label: 'Median', num: true, fmt: fmt.ms },
      { key: 'max', label: 'Max', num: true, fmt: fmt.ms },
      { key: 'skew', label: 'Skew', num: true, render: (r) => r.skew >= 4 && r.max > 10000 ? badge(r.skew >= 10 ? 'serious' : 'warning', r.skew.toFixed(1) + '×') : (r.skew ? r.skew.toFixed(1) + '×' : '–') },
      { key: 'inputBytes', label: 'Input', num: true, fmt: fmt.bytes },
      { key: 'shuffleRead', label: 'Shuffle R', num: true, fmt: fmt.bytes },
      { key: 'shuffleWrite', label: 'Shuffle W', num: true, fmt: fmt.bytes },
      { key: 'diskSpill', label: 'Spill', num: true, render: (r) => r.diskSpill ? badge('serious', fmt.bytes(r.diskSpill)) : '–' },
      { key: 'gcRatio', label: 'GC', num: true, fmt: (v) => fmt.pct(v, 0) }
    ], { onRowClick: (r) => { clear(detail); detail.appendChild(card(null, stageDetail(r))); detail.scrollIntoView({ behavior: 'smooth' }); }, sort: { key: 'id', dir: 'asc' }, maxHeight: 520 }))));
    el.appendChild(detail);
    const worst = [...R.stages].sort((a, b) => b.duration - a.duration)[0];
    if (worst) detail.appendChild(card(null, stageDetail(worst)));
  }

  function jobsTab(el) {
    el.appendChild(h('div', { class: 'card mt-16' }, h('div', { class: 'card-body flush' }, table(R.jobs, [
      { key: 'id', label: 'Job', num: true },
      { key: 'description', label: 'Description', render: (r) => h('div', null, h('div', { style: { fontWeight: 600 } }, r.description || r.callSite || '—'), r.error ? h('div', { class: 'muted ellipsis', style: { maxWidth: '520px' } }, r.error) : null) },
      { key: 'status', label: 'Result', render: (r) => badge(r.status, r.result.replace('Job', '')) },
      { key: 'duration', label: 'Duration', num: true, fmt: fmt.ms, bar: { color: 'var(--s1)' } },
      { key: 'stageIds', label: 'Stages', render: (r) => r.stageIds.join(', ') },
      { key: 'sqlId', label: 'SQL', num: true, fmt: (v) => v === null ? '–' : String(v) }
    ], { sort: { key: 'id', dir: 'asc' } }))));
  }

  function executorsTab(el) {
    const grid = h('div', { class: 'grid' }); el.appendChild(grid);
    const ex = R.executors.filter((x) => x.id !== 'driver');
    grid.appendChild(card('Task time per executor', Charts.hbars(ex.map((x) => ({ label: `Executor ${x.id} · ${x.host || ''}`, value: x.duration, color: x.removeReason ? 'var(--s8)' : 'var(--s1)', extra: [{ k: 'Tasks', v: fmt.num(x.tasks) }, { k: 'Failed', v: fmt.num(x.failed) }] })), { fmt: fmt.ms, labelWidth: '50%' }), { span: 5, hint: 'red = removed during run' }));
    grid.appendChild(card('Executors', table(R.executors, [
      { key: 'id', label: 'ID', sortValue: (r) => (r.id === 'driver' ? -1 : +r.id) },
      { key: 'host', label: 'Host', render: (r) => h('span', { class: 'mono' }, r.host || '—') },
      { key: 'cores', label: 'Cores', num: true },
      { key: 'tasks', label: 'Tasks', num: true, fmt: (v, r) => fmt.num(v) + (r.failed ? ` (${r.failed}✕)` : '') },
      { key: 'duration', label: 'Task time', num: true, fmt: fmt.ms },
      { key: 'utilization', label: 'Util.', num: true, fmt: (v) => v === null ? '–' : fmt.pct(v, 0) },
      { key: 'gcRatio', label: 'GC', num: true, fmt: (v) => fmt.pct(v, 0) },
      { key: 'shuffleRead', label: 'Shuffle R', num: true, fmt: fmt.bytes },
      { key: 'removeReason', label: 'Removed', render: (r) => r.removeReason ? h('span', { title: r.removeReason }, badge('serious', 'removed')) : '–' }
    ], { search: false, maxHeight: 420 }), { span: 7, flush: true }));
    if (R.failReasons.length) grid.appendChild(card('Task failure reasons', Charts.hbars(R.failReasons.map((f) => ({ label: f.reason, value: f.count, status: 'critical' })), { fmt: fmt.num, labelWidth: '80%' }), { span: 12 }));
  }

  function sqlTab(el) {
    if (!R.sql.length) { el.appendChild(card(null, empty('∅', 'No SQL executions', 'This application did not use the DataFrame / SQL API.'))); return; }
    const planBox = h('div', { class: 'mt-16' });
    el.appendChild(h('div', { class: 'card mt-16' }, h('div', { class: 'card-body flush' }, table(R.sql, [
      { key: 'id', label: 'ID', num: true },
      { key: 'description', label: 'Query', render: (r) => h('div', { class: 'ellipsis', style: { maxWidth: '620px', fontWeight: 600 }, title: r.description }, r.description) },
      { key: 'duration', label: 'Duration', num: true, fmt: fmt.ms, bar: { color: 'var(--s7)' } },
      { key: 'jobs', label: 'Jobs', render: (r) => r.jobs.join(', ') || '–' },
      { key: 'error', label: 'Status', render: (r) => r.error ? badge('critical', 'failed') : badge('good', 'ok') }
    ], { onRowClick: (r) => { clear(planBox); planBox.appendChild(card(`Physical plan · query ${r.id}`, h('pre', { class: 'code' }, r.plan || 'No plan recorded'), { tools: [btn('Open in editor', () => post('openPlan', { plan: r.plan }), { sm: true })] })); } }))));
    el.appendChild(planBox);
  }

  function configTab(el) {
    const rows = Object.entries(R.sparkProps).map(([k, v]) => ({ key: k, value: /password|secret|token|credential|access\.key/i.test(k) ? '••••••' : v, notable: NOTABLE.test(k) }));
    el.appendChild(h('div', { class: 'card mt-16' }, h('div', { class: 'card-body flush' }, table(rows, [
      { key: 'key', label: 'Property', render: (r) => h('span', { class: 'mono', style: { fontWeight: r.notable ? 700 : 400 } }, r.key, r.notable ? h('span', { class: 'pill', style: { marginLeft: '6px' } }, 'tuning') : null) },
      { key: 'value', label: 'Value', render: (r) => h('span', { class: 'mono' }, String(r.value)) }
    ], { sort: { key: 'key', dir: 'asc' }, maxHeight: 640, placeholder: 'Search properties…', pageSize: 500 }))));
  }

  function exportReport() {
    const t = R.totals; const a = R.app;
    const md = [`# Spark application report — ${a.name}`, '', `App ID: \`${a.id}\` · Spark ${a.sparkVersion} · ${fmt.ms(a.duration)}`, '',
      '| Metric | Value |', '|---|---|', `| Health score | **${R.score}/100** |`, `| Jobs / stages / tasks | ${t.jobs} / ${t.stages} / ${t.tasks} |`, `| Failed tasks | ${t.failedTasks} |`,
      `| Executors (peak cores) | ${t.executors} (${t.maxCores}) |`, `| Utilisation | ${t.utilization === null ? '–' : fmt.pct(t.utilization, 0)} |`, `| Input / output | ${fmt.bytes(t.inputBytes)} / ${fmt.bytes(t.outputBytes)} |`,
      `| Shuffle read / write | ${fmt.bytes(t.shuffleRead)} / ${fmt.bytes(t.shuffleWrite)} |`, `| Disk spill | ${fmt.bytes(t.diskSpill)} |`, '',
      '## Insights', '', ...R.insights.map((i) => `- **${i.severity.toUpperCase()}** (${i.category}) ${i.title}  \n  ${i.detail}  \n  _Fix:_ ${i.fix}`), '',
      '## Slowest stages', '', '| Stage | Name | Duration | Tasks | Median | Max | Skew | Spill |', '|---|---|---|---|---|---|---|---|',
      ...[...R.stages].sort((x, y) => y.duration - x.duration).slice(0, 10).map((s) => `| ${s.id} | ${s.name} | ${fmt.ms(s.duration)} | ${s.tasks} | ${fmt.ms(s.median)} | ${fmt.ms(s.max)} | ${s.skew.toFixed(1)}× | ${fmt.bytes(s.diskSpill)} |`)];
    post('exportReport', { markdown: md.join('\n') });
  }

  post('ready');
})();
