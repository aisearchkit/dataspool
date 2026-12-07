import { spawn } from 'node:child_process';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';

const [sourceBase, sourceToken, targetBase, targetToken, migrationId] = process.argv.slice(2);
if (![sourceBase, sourceToken, targetBase, targetToken, migrationId].every(Boolean)) {
  throw new Error('usage: lifecycle_federated_migration_browser.mjs SOURCE_BASE SOURCE_TOKEN TARGET_BASE TARGET_TOKEN MIGRATION_ID');
}
const headers = token => ({ authorization: `Bearer ${token}` });
async function get(base, token, path) {
  const response = await fetch(`${base}${path}`, { headers: headers(token), cache: 'no-store' });
  if (!response.ok) throw new Error(`${path}: HTTP ${response.status} ${await response.text()}`);
  return response.json();
}
async function migration() {
  const result = await get(sourceBase, sourceToken, '/api/v1/federation/migrations');
  const value = result.migrations?.find(item => item.migration_id === migrationId);
  if (!value) throw new Error(`Migration ${migrationId} disappeared`);
  return value;
}
async function task(base, token, taskId) {
  if (!taskId) return null;
  const result = await get(base, token, '/api/v1/tasks');
  return result.tasks?.find(item => item.task_id === taskId) || null;
}
async function shards(base, token, taskId) {
  if (!taskId) return [];
  const result = await get(base, token, `/api/v1/tasks/${encodeURIComponent(taskId)}/shards`);
  return result.shards || [];
}
async function hasActiveLease(base, token, taskId) {
  const values = await shards(base, token, taskId);
  return values.length > 0 && values.every(shard => shard.lease_id && shard.lease_expires_at);
}
async function hasReleasedLease(base, token, taskId) {
  const values = await shards(base, token, taskId);
  return values.length > 0 && values.every(shard => shard.lease_id == null && shard.lease_expires_at == null);
}
const stateName = value => typeof value === 'string' ? value.toLowerCase()
  : value && typeof value === 'object' ? Object.keys(value)[0]?.toLowerCase() : 'unknown';
async function waitFor(label, predicate, timeout = 30000) {
  const deadline = Date.now() + timeout;
  let last;
  while (Date.now() < deadline) {
    last = await predicate();
    if (last) return last;
    await delay(200);
  }
  throw new Error(`Timed out waiting for ${label}; last observation=${JSON.stringify(last)}`);
}

const chromePath = process.env.CHROME_BIN || '/usr/bin/google-chrome';
const profile = await mkdtemp(join(tmpdir(), 'dataspool-migration-lifecycle-'));
const chrome = spawn(chromePath, [
  '--headless=new', '--no-sandbox', '--disable-gpu', '--disable-dev-shm-usage',
  '--disable-background-networking', '--no-first-run', '--no-default-browser-check',
  '--remote-debugging-address=127.0.0.1', '--remote-debugging-port=0',
  `--user-data-dir=${profile}`, 'about:blank',
], { stdio: 'ignore' });
let socket;
try {
  const activePortFile = join(profile, 'DevToolsActivePort');
  let activePort;
  for (let attempt = 0; attempt < 120; attempt++) {
    try { activePort = (await readFile(activePortFile, 'utf8')).trim().split(/\s+/)[0]; break; }
    catch { if (chrome.exitCode !== null) throw new Error(`Chrome exited with ${chrome.exitCode}`); await delay(100); }
  }
  if (!activePort) throw new Error('Chrome DevTools did not become ready');
  const opened = await fetch(`http://127.0.0.1:${activePort}/json/new?${encodeURIComponent(`${sourceBase}/admin/migrations`)}`, { method: 'PUT' });
  if (!opened.ok) throw new Error(`Chrome could not open Migration Monitor: HTTP ${opened.status}`);
  const tab = await opened.json();
  socket = new WebSocket(tab.webSocketDebuggerUrl);
  let nextId = 0;
  const pending = new Map();
  socket.addEventListener('message', event => {
    const message = JSON.parse(event.data);
    if (!message.id || !pending.has(message.id)) return;
    const { resolve, reject } = pending.get(message.id);
    pending.delete(message.id);
    if (message.error) reject(new Error(message.error.message)); else resolve(message.result);
  });
  await new Promise((resolve, reject) => {
    socket.addEventListener('open', resolve, { once: true });
    socket.addEventListener('error', reject, { once: true });
  });
  const command = (method, params = {}) => new Promise((resolve, reject) => {
    const id = ++nextId; pending.set(id, { resolve, reject }); socket.send(JSON.stringify({ id, method, params }));
  });
  const evaluate = async expression => {
    const result = await command('Runtime.evaluate', { expression, returnByValue: true, awaitPromise: true });
    if (result.exceptionDetails) throw new Error(result.exceptionDetails.text || 'browser evaluation failed');
    return result.result?.value;
  };
  await command('Page.enable'); await command('Runtime.enable');
  await command('Page.navigate', { url: `${sourceBase}/admin/migrations` });
  await waitFor('Migration Monitor page', async () => evaluate("document.readyState === 'complete' && !!document.querySelector('#connect')").catch(() => false));
  await evaluate(`document.querySelector('#token').value=${JSON.stringify(sourceToken)};document.querySelector('#connect').click();true`);
  await waitFor('authenticated operator session', async () => {
    const value = await evaluate("document.querySelector('#connection')?.textContent");
    if (value === 'Connection failed') throw new Error(await evaluate("document.querySelector('#message').textContent"));
    return value === 'Connected · operator API';
  });
  const clickAction = action => evaluate(`(()=>{window.confirm=()=>true;const row=Array.from(document.querySelectorAll('[data-view]')).find(node=>node.dataset.view===${JSON.stringify(migrationId)})?.closest('tr');const button=row?.querySelector('[data-action="${action}"]');if(!button||button.disabled)throw new Error('Expected enabled ${action} action for ${migrationId}');button.click();return true})()`);
  const inspect = () => evaluate(`(()=>{const button=Array.from(document.querySelectorAll('[data-view]')).find(node=>node.dataset.view===${JSON.stringify(migrationId)});if(!button)throw new Error('Migration row missing');button.click();return true})()`);
  const taskState = async (base, token, taskId) => stateName((await task(base, token, taskId))?.state);
  const initial = await waitFor('initial Running migration', async () => {
    const value = await migration();
    return value.state === 'running' && value.source_task_id && value.remote_task_id
      && await hasActiveLease(sourceBase, sourceToken, value.source_task_id)
      && await hasActiveLease(targetBase, targetToken, value.remote_task_id) ? value : false;
  });
  const initialGeneration = initial.generation;
  const originalSourceId = initial.source_task_id;
  const originalTargetId = initial.remote_task_id;

  await clickAction('paused');
  await waitFor('bilateral Pause', async () => {
    const value = await migration();
    return value.state === 'paused'
      && await taskState(sourceBase, sourceToken, originalSourceId) === 'paused'
      && await taskState(targetBase, targetToken, originalTargetId) === 'paused'
      && await hasReleasedLease(sourceBase, sourceToken, originalSourceId)
      && await hasReleasedLease(targetBase, targetToken, originalTargetId) ? value : false;
  });
  const sourceCheckpointBefore = await get(sourceBase, sourceToken, `/api/v1/tasks/${originalSourceId}/shards`);
  const checkpointSignature = value => JSON.stringify((value.shards || []).map(shard => ({
    shard_id: shard.shard_id, records_processed: shard.records_processed,
    bytes_processed: shard.bytes_processed, checkpoint_digest: shard.checkpoint_digest,
  })));
  const targetCheckpointSignature = value => value == null ? null : JSON.stringify({
    processed_records: value.processed_records,
    processed_bytes: value.processed_bytes,
    shards: (value.shards || []).map(shard => ({
      shard_id: shard.shard_id, processed_records: shard.processed_records,
      processed_bytes: shard.processed_bytes, checkpoint: shard.checkpoint,
    })),
  });
  const sourceCheckpointSignature = checkpointSignature(sourceCheckpointBefore);
  const targetCheckpointBefore = targetCheckpointSignature((await migration()).remote_checkpoint);

  await clickAction('preparing');
  await waitFor('bilateral Resume', async () => {
    const value = await migration();
    return value.state === 'running'
      && await taskState(sourceBase, sourceToken, originalSourceId) === 'running'
      && await taskState(targetBase, targetToken, originalTargetId) === 'running'
      && await hasActiveLease(sourceBase, sourceToken, originalSourceId)
      && await hasActiveLease(targetBase, targetToken, originalTargetId) ? value : false;
  });
  const sourceCheckpointAfter = await get(sourceBase, sourceToken, `/api/v1/tasks/${originalSourceId}/shards`);
  const targetCheckpointAfter = targetCheckpointSignature((await migration()).remote_checkpoint);
  if (checkpointSignature(sourceCheckpointAfter) !== sourceCheckpointSignature
      || targetCheckpointAfter !== targetCheckpointBefore) {
    throw new Error('Pause/Resume changed or regressed a durable Source/Target shard checkpoint');
  }

  const beforeFailure = await migration();
  const failedResponse = await fetch(`${sourceBase}/api/v1/federation/migrations/${encodeURIComponent(migrationId)}/transition`, {
    method: 'POST', headers: { ...headers(sourceToken), 'content-type': 'application/json' },
    body: JSON.stringify({ next_state: 'failed', expected_generation: beforeFailure.generation,
      request_id: `browser-lifecycle-fail-${crypto.randomUUID()}`, error: 'E2E retry precondition' }),
  });
  if (!failedResponse.ok) throw new Error(`Could not establish failed state for Retry: HTTP ${failedResponse.status} ${await failedResponse.text()}`);
  await waitFor('failed generation compensation', async () => {
    const value = await migration();
    return value.state === 'failed'
      && await taskState(sourceBase, sourceToken, originalSourceId) === 'cancelled'
      && await taskState(targetBase, targetToken, originalTargetId) === 'cancelled'
      && await hasReleasedLease(sourceBase, sourceToken, originalSourceId)
      && await hasReleasedLease(targetBase, targetToken, originalTargetId) ? value : false;
  });
  await evaluate("document.querySelector('#refresh').click();true");
  await waitFor('failed generation rendered in Migration Monitor', async () => evaluate(`(()=>{const row=Array.from(document.querySelectorAll('[data-view]')).find(node=>node.dataset.view===${JSON.stringify(migrationId)})?.closest('tr');return row?.querySelector('.state.failed')!==null})()`));
  await inspect();
  await clickAction('preparing');
  const retried = await waitFor('Retry provisioning a new generation', async () => {
    const value = await migration();
    return value.generation === initialGeneration + 1 && value.state === 'running'
      && value.source_task_id && value.remote_task_id
      && value.source_task_id !== originalSourceId && value.remote_task_id !== originalTargetId
      && await hasActiveLease(sourceBase, sourceToken, value.source_task_id)
      && await hasActiveLease(targetBase, targetToken, value.remote_task_id) ? value : false;
  }, 45000);
  if (retried.remote_checkpoint != null) throw new Error('Retry retained the previous generation Target checkpoint');
  const stale = await fetch(`${sourceBase}/api/v1/federation/migrations/${encodeURIComponent(migrationId)}/transition`, {
    method: 'POST', headers: { ...headers(sourceToken), 'content-type': 'application/json' },
    body: JSON.stringify({ next_state: 'paused', expected_generation: initialGeneration,
      request_id: `browser-lifecycle-stale-${crypto.randomUUID()}`, error: null }),
  });
  if (stale.status !== 409) throw new Error(`Stale generation was not fenced (expected HTTP 409, got ${stale.status})`);
  if (await taskState(sourceBase, sourceToken, originalSourceId) !== 'cancelled'
      || await taskState(targetBase, targetToken, originalTargetId) !== 'cancelled'
      || !(await hasReleasedLease(sourceBase, sourceToken, originalSourceId))
      || !(await hasReleasedLease(targetBase, targetToken, originalTargetId))) {
    throw new Error('Retry did not leave the previous generation tasks terminal');
  }

  await inspect();
  await clickAction('cancelled');
  await waitFor('bilateral Cancel', async () => {
    const value = await migration();
    return value.state === 'cancelled'
      && await taskState(sourceBase, sourceToken, retried.source_task_id) === 'cancelled'
      && await taskState(targetBase, targetToken, retried.remote_task_id) === 'cancelled'
      && await hasReleasedLease(sourceBase, sourceToken, retried.source_task_id)
      && await hasReleasedLease(targetBase, targetToken, retried.remote_task_id) ? value : false;
  });
  console.log('PASS: Chrome triggered Pause and Resume while both real WorkerPools held shard leases; both Raft task stores reported Paused/Running');
  console.log('PASS: Source checkpoint digests and Target durable checkpoint contents remained stable across Pause/Resume');
  console.log('PASS: failed-generation compensation cancelled both tasks before browser-triggered Retry');
  console.log(`PASS: Retry advanced generation ${initialGeneration} → ${retried.generation}, replaced both task IDs, and cleared the old checkpoint`);
  console.log('PASS: stale-generation mutation was rejected with HTTP 409');
  console.log('PASS: Chrome-triggered Cancel stopped both active WorkerPools and released both generation-2 shard leases');
} finally {
  socket?.close();
  chrome.kill('SIGTERM');
  await Promise.race([new Promise(resolve => chrome.once('exit', resolve)), delay(3000)]);
  await rm(profile, { recursive: true, force: true, maxRetries: 10, retryDelay: 100 });
}
