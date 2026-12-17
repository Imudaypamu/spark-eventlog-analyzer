'use strict';
const vscode = require('vscode');
const path = require('path');
const fs = require('fs');
const { analyzePath } = require('./lib/eventlog');
const { createPanel, openUntitled } = require('./lib/panel');

const recent = [];

async function analyze(context, target) {
  let p = target;
  if (!p) {
    const pick = await vscode.window.showOpenDialog({ canSelectMany: false, canSelectFolders: true, canSelectFiles: true, openLabel: 'Analyze event log',
      filters: { 'Spark event logs': ['json', 'gz', 'inprogress', 'log', '*'], 'All files': ['*'] } });
    if (!pick || !pick.length) return;
    p = pick[0].fsPath;
  }
  if (p instanceof vscode.Uri) p = p.fsPath;
  const result = await vscode.window.withProgress({ location: vscode.ProgressLocation.Notification, title: `Analyzing ${path.basename(p)}`, cancellable: false }, async (progress) => {
    let last = 0;
    return analyzePath(p, (read, total) => {
      const pct = Math.floor((read / total) * 100);
      if (pct > last) { progress.report({ increment: pct - last, message: `${pct}% of ${(total / 1048576).toFixed(1)} MB` }); last = pct; }
    });
  });
  if (!result.totals.tasks && !result.app.name) {
    vscode.window.showWarningMessage('No Spark events found. Make sure this is a Spark event log (spark.eventLog.enabled=true), not a driver log.');
    return;
  }
  if (!recent.includes(p)) { recent.unshift(p); recent.splice(8); context.globalState.update('recent', recent); }
  const { panel, reused, post } = createPanel(context, {
    viewType: 'sparkEventLog.dashboard', key: p, title: `Spark: ${result.app.name || path.basename(p)}`, script: 'app.js',
    onMessage: async (msg) => {
      if (msg.type === 'exportReport') await openUntitled(msg.payload.markdown, 'markdown');
      else if (msg.type === 'openPlan') await openUntitled(msg.payload.plan, 'sparkplan');
      else if (msg.type === 'exportJson') {
        const target = await vscode.window.showSaveDialog({ filters: { JSON: ['json'] }, defaultUri: vscode.Uri.file(p.replace(/(\.gz|\.json)?$/, '') + '.summary.json') });
        if (target) { fs.writeFileSync(target.fsPath, JSON.stringify(result, null, 2)); vscode.window.showInformationMessage('Summary saved.'); }
      } else if (msg.type === 'ready') post('result', result);
    }
  });
  if (reused) post('result', result);
  return panel;
}

function looksLikeEventLog(doc) {
  if (doc.uri.scheme !== 'file') return false;
  const head = doc.getText(new vscode.Range(0, 0, 2, 0));
  return /"Event"\s*:\s*"SparkListener(LogStart|ApplicationStart|EnvironmentUpdate)"/.test(head);
}

function activate(context) {
  recent.push(...(context.globalState.get('recent') || []));
  const prompted = new Set();
  context.subscriptions.push(
    vscode.commands.registerCommand('sparkEventLog.open', (uri) => analyze(context, uri)),
    vscode.commands.registerCommand('sparkEventLog.openSample', () => analyze(context, path.join(context.extensionPath, 'samples', 'nightly-sales-etl.eventlog.gz'))),
    vscode.commands.registerCommand('sparkEventLog.openRecent', async () => {
      const items = (context.globalState.get('recent') || []).filter((p) => fs.existsSync(p));
      if (!items.length) { vscode.window.showInformationMessage('No recent event logs.'); return; }
      const pick = await vscode.window.showQuickPick(items.map((p) => ({ label: path.basename(p), description: path.dirname(p), p })));
      if (pick) analyze(context, pick.p);
    }),
    vscode.workspace.onDidOpenTextDocument(async (doc) => {
      if (prompted.has(doc.uri.toString()) || !looksLikeEventLog(doc)) return;
      prompted.add(doc.uri.toString());
      const a = await vscode.window.showInformationMessage('This looks like a Spark event log.', 'Analyze in dashboard');
      if (a) analyze(context, doc.uri);
    })
  );
}
function deactivate() {}
module.exports = { activate, deactivate };
