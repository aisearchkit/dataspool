import { spawn } from 'node:child_process';
import { setTimeout as delay } from 'node:timers/promises';
import fs from 'node:fs/promises';

const [base, peerBase, token, actor, rotationId, requestId] = process.argv.slice(2);
if (![base, peerBase, token, actor, rotationId, requestId].every(Boolean)) {
  throw new Error('usage: node smoke_trust_rotation_recovery_browser.mjs BASE PEER_BASE TOKEN ACTOR ROTATION_ID REQUEST_ID');
}
const chrome = spawn(process.env.CHROME_BIN || 'google-chrome', [
  '--headless=new', '--no-sandbox', '--disable-gpu', '--disable-dev-shm-usage',
  '--disable-background-networking', '--no-first-run', '--no-default-browser-check',
  '--remote-debugging-port=0', '--user-data-dir=/tmp/dataspool-trust-recovery-chrome-' + process.pid,
  'about:blank',
], { stdio: 'ignore' });
let socket;
try {
  const profile = `/tmp/dataspool-trust-recovery-chrome-${process.pid}`;
  const portFile = `${profile}/DevToolsActivePort`;
  let port;
  for (let i = 0; i < 150; i++) {
    try { port = (await fs.readFile(portFile, 'utf8')).trim().split(/\s+/)[0]; break; }
    catch { if (chrome.exitCode !== null) throw new Error(`Chrome exited early (${chrome.exitCode})`); await delay(100); }
  }
  if (!port) throw new Error('Chrome DevTools did not become ready');
  const opened = await fetch(`http://127.0.0.1:${port}/json/new?${encodeURIComponent(`${base}/admin/trust-rotations`)}`, { method: 'PUT' });
  if (!opened.ok) throw new Error(`Chrome could not open operator UI: HTTP ${opened.status}`);
  const tab = await opened.json();
  socket = new WebSocket(tab.webSocketDebuggerUrl);
  let sequence = 0;
  const pending = new Map();
  socket.addEventListener('message', event => {
    const message = JSON.parse(event.data);
    if (!pending.has(message.id)) return;
    const entry = pending.get(message.id); pending.delete(message.id);
    if (message.error) entry.reject(new Error(message.error.message)); else entry.resolve(message.result);
  });
  await new Promise((resolve, reject) => {
    socket.addEventListener('open', resolve, { once: true });
    socket.addEventListener('error', reject, { once: true });
  });
  const command = (method, params = {}) => new Promise((resolve, reject) => {
    const id = ++sequence; pending.set(id, { resolve, reject });
    socket.send(JSON.stringify({ id, method, params }));
  });
  const evaluate = async expression => {
    const result = await command('Runtime.evaluate', { expression, returnByValue: true, awaitPromise: true });
    if (result.exceptionDetails) throw new Error(result.exceptionDetails.text || 'browser evaluation failed');
    return result.result?.value;
  };
  const waitFor = async (expression, description, timeoutMs = 30000) => {
    const deadline = Date.now() + timeoutMs;
    while (Date.now() < deadline) {
      try { if (await evaluate(expression)) return; } catch {}
      await delay(150);
    }
    throw new Error(`timed out waiting for ${description}`);
  };

  await command('Page.enable'); await command('Runtime.enable');
  await command('Page.navigate', { url: `${base}/admin/trust-rotations` });
  await waitFor("document.readyState === 'complete' && !!document.querySelector('#connect')", 'operator UI load');
  await evaluate(`window.confirm = () => true; document.querySelector('#token').value = ${JSON.stringify(token)}; document.querySelector('#connect').click(); true`);
  await waitFor(`document.querySelector('#connection-label')?.textContent === ${JSON.stringify(`Connected · ${actor} (admin)`)} && !!document.querySelector('#rotation-rows [data-open]')`, 'authenticated rotation registry');
  await evaluate("document.querySelector('#rotation-rows [data-open]').click(); true");
  await waitFor("document.querySelector('#recover-box').style.display === 'block' && typeof document.querySelector('#confirm-rotation').oninput === 'function' && typeof document.querySelector('#recover').onclick === 'function'", 'server-recommended forward recovery controls');
  await evaluate(`document.querySelector('#confirm-rotation').value = ${JSON.stringify(rotationId)}; document.querySelector('#request-id').value = ${JSON.stringify(requestId)}; document.querySelector('#confirm-rotation').dispatchEvent(new Event('input')); document.querySelector('#request-id').dispatchEvent(new Event('input')); true`);
  if (!(await evaluate("!document.querySelector('#recover').disabled"))) throw new Error('full rotation-ID confirmation did not enable recovery');
  await evaluate("document.querySelector('#recover').click(); true");
  await waitFor(`document.querySelector('#recover-result').textContent.includes(${JSON.stringify('Recovery outcome is not confirmed')}) && document.querySelector('#recover-result').textContent.includes(${JSON.stringify(requestId)})`, 'browser-visible uncertain outcome after API process crash');

  // The Rust parent waits for the crash marker and restarts the exact member
  // process on its persistent RocksDB/Raft directory before this probe succeeds.
  let sessionReady = false;
  for (let i = 0; i < 360; i++) {
    try {
      const response = await fetch(`${base}/api/v1/session`, { headers: { Authorization: `Bearer ${token}` }, cache: 'no-store' });
      if (response.ok) { sessionReady = true; break; }
    } catch {}
    await delay(250);
  }
  if (!sessionReady) throw new Error('Source operator API did not recover after the Raft process restart');
  await evaluate("document.querySelector('#refresh').click(); true");
  await waitFor(`document.querySelector('#connection-label')?.textContent === ${JSON.stringify(`Connected · ${actor} (admin)`)} && !!document.querySelector('#rotation-rows [data-open]')`, 'registry reload from restarted Source process');
  await evaluate("document.querySelector('#rotation-rows [data-open]').click(); true");
  await waitFor("document.querySelector('#local-view').textContent.includes('Overlap') && document.querySelector('#peer-view').textContent.includes('Overlap')", 'bilateral Overlap state in refreshed UI');

  const sourceAuditResponse = await fetch(`${base}/api/v1/federation/trust-rotations/${encodeURIComponent(rotationId)}/audit?limit=100`, { headers: { Authorization: `Bearer ${token}` }, cache: 'no-store' });
  if (!sourceAuditResponse.ok) throw new Error(`Source Raft audit HTTP ${sourceAuditResponse.status}`);
  const sourceAudit = await sourceAuditResponse.json();
  const expected = event => event.actor === actor && event.request_id === requestId && event.action === 'federation.trust_rotation.recover' && event.outcome === 'committed' && event.log_index > 0;
  const sourceMatches = sourceAudit.filter(expected);
  if (sourceMatches.length !== 1) throw new Error(`Source Raft audit must contain exactly one committed browser operation: ${JSON.stringify(sourceAudit)}`);
  const sourceOutcome = sourceMatches[0];

  const peerDiagnosticsResponse = await fetch(`${peerBase}/api/v1/federation/trust-rotations/${encodeURIComponent(rotationId)}/diagnostics`, { headers: { Authorization: `Bearer ${token}` }, cache: 'no-store' });
  if (!peerDiagnosticsResponse.ok) throw new Error(`Target bilateral diagnostics HTTP ${peerDiagnosticsResponse.status}`);
  const peerDiagnostics = await peerDiagnosticsResponse.json();
  if (peerDiagnostics.local.phase !== 'overlap' || peerDiagnostics.peer.phase !== 'overlap') throw new Error(`Target Raft state does not agree: ${JSON.stringify(peerDiagnostics)}`);
  if (peerDiagnostics.local.local_activation_expires_at_ms !== peerDiagnostics.peer.peer_activation_expires_at_ms || peerDiagnostics.local.peer_activation_expires_at_ms !== peerDiagnostics.peer.local_activation_expires_at_ms) {
    throw new Error(`bilateral activation deadlines diverged: ${JSON.stringify(peerDiagnostics)}`);
  }
  const peerAuditResponse = await fetch(`${peerBase}/api/v1/federation/trust-rotations/${encodeURIComponent(rotationId)}/audit?limit=100`, { headers: { Authorization: `Bearer ${token}` }, cache: 'no-store' });
  if (!peerAuditResponse.ok) throw new Error(`Target Raft audit HTTP ${peerAuditResponse.status}`);
  const peerAudit = await peerAuditResponse.json();
  const peerMatches = peerAudit.filter(expected);
  if (peerMatches.length !== 1) throw new Error(`Target Raft audit must contain exactly one committed browser operation: ${JSON.stringify(peerAudit)}`);
  const peerOutcome = peerMatches[0];
  if (sourceOutcome.request_id !== peerOutcome.request_id || sourceOutcome.actor !== peerOutcome.actor || sourceOutcome.action !== peerOutcome.action || sourceOutcome.outcome !== peerOutcome.outcome) {
    throw new Error(`bilateral operator audit identity mismatch: source=${JSON.stringify(sourceOutcome)} target=${JSON.stringify(peerOutcome)}`);
  }
  const uiAuditText = await evaluate("[...document.querySelectorAll('#audit-rows tr')].map(row => row.textContent).join(' | ')");
  if (!uiAuditText.includes(actor) || !uiAuditText.includes(requestId) || !uiAuditText.includes('committed')) throw new Error(`refreshed UI audit table does not show committed browser operation: ${uiAuditText}`);

  console.log(`PASS: real Chrome submitted server-constrained recovery as ${actor} (${requestId})`);
  console.log('PASS: Source API/Raft process was killed after bilateral outcome audit commit and before HTTP response');
  console.log('PASS: restarted process and browser refresh recovered both Raft views as Overlap with matching expiry');
  console.log(`PASS: both Raft audit logs contain the same committed operator identity and request (indexes ${sourceOutcome.log_index}/${peerOutcome.log_index})`);
} finally {
  socket?.close();
  chrome.kill('SIGTERM');
  await fs.rm(`/tmp/dataspool-trust-recovery-chrome-${process.pid}`, { recursive: true, force: true }).catch(() => {});
}
