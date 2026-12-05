import { spawn } from 'node:child_process';
import { createServer } from 'node:http';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';

const chromePath = process.env.CHROME_BIN || '/usr/bin/google-chrome';
const token = 'federated-migration-browser-token';
const sourceTaskId = '550e8400-e29b-41d4-a716-446655440000';
const targetTaskId = '550e8400-e29b-41d4-a716-446655440001';
let verificationRequests = 0;
let verificationAuthorized = false;
let verificationPageSize = 0;
let preflightRequests = 0;
let migrationCreateRequests = 0;
let preflightPayload;
let migrationCreatePayload;
const html = await readFile(new URL('../web/migrations.html', import.meta.url));
const migration = {
  migration_id: 'browser-migration-001', task_name: 'browser-migration',
  source_cluster: 'source-cluster', target_cluster: 'target-cluster',
  task_id: '550e8400-e29b-41d4-a716-446655440002',
  source_task_id: sourceTaskId, remote_task_id: targetTaskId,
  remote_task_state: 'completed', state: 'completed', generation: 4,
  priority: 1, retry_budget: 2, required_capabilities: ['task-provisioning'],
  source_type: 'document', sink_type: 'document', verification_supported: true,
  created_at_ms: 1_800_000_000_000, updated_at_ms: 1_800_000_000_100,
  last_reconciled_at_ms: 1_800_000_000_100,
  remote_checkpoint: {
    total_shards: 1, pending_shards: 0, running_shards: 0,
    completed_shards: 1, failed_shards: 0, processed_records: 3,
    processed_bytes: 300, elapsed_ms: 100, throughput_docs_per_sec: 30,
    shards: [{ shard_id: 'target-shard-0', state: 'completed', assigned_node: 'target-node', processed_records: 3, processed_bytes: 300, fencing_token: 2 }],
  },
};
const migrations = [migration];
const sourceTask = {
  task_id: sourceTaskId, name: 'browser-source-producer',
  state: { Completed: { finished_at: '2026-12-05T00:00:00Z', stats: { docs_processed: 3, bytes_processed: 300, duration_ms: 100 } } },
  shard_count: 1, completed_shards: 1, failed_shards: 0,
  docs_processed: 3, bytes_processed: 300, updated_at_ms: 1_800_000_000_100,
};
const verification = {
  source: { index: 'orders-source', document_count: 3, id_set_digest: 'source-id-digest', content_digest: 'source-content-digest' },
  target: { index: 'orders-target', document_count: 3, id_set_digest: 'target-id-digest', content_digest: 'target-content-digest' },
  count_matches: true, id_set_matches: true, content_matches: true, is_consistent: true,
};
const send = (response, status = 200) => ({ status, headers: { 'content-type': 'application/json', 'cache-control': 'no-store' }, body: JSON.stringify(response) });
const server = createServer(async (request, response) => {
  const url = new URL(request.url, 'http://127.0.0.1');
  if (url.pathname === '/admin/migrations') {
    response.writeHead(200, { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-store' });
    response.end(html);
    return;
  }
  if (request.headers.authorization !== `Bearer ${token}`) {
    const result = send({ error: 'unauthorized' }, 401);
    response.writeHead(result.status, result.headers); response.end(result.body); return;
  }
  let result;
  if (request.method === 'GET' && url.pathname === '/api/v1/federation/clusters') {
    result = send({ total: 2, clusters: [
      { cluster_id: 'source-cluster', endpoint: 'https://source.example.test:9443', version: '3.0.0', capabilities: ['task-provisioning', 'distributed-commit'], status: 'healthy', last_seen_at_ms: 1_800_000_000_000 },
      { cluster_id: 'target-cluster', endpoint: 'https://target.example.test:9443', version: '3.0.0', capabilities: ['task-provisioning', 'distributed-commit'], status: 'healthy', last_seen_at_ms: 1_800_000_000_000 },
    ] });
  } else if (request.method === 'GET' && url.pathname === '/api/v1/federation/migrations') {
    result = send({ total: migrations.length, migrations });
  } else if (request.method === 'GET' && url.pathname === '/api/v1/tasks') {
    result = send({ total: 1, tasks: [sourceTask] });
  } else if (request.method === 'GET' && url.pathname === `/api/v1/tasks/${sourceTaskId}/shards`) {
    result = send({ total: 1, shards: [{ shard_id: 'source-shard-0', state: { Completed: { docs_processed: 3 } }, records_processed: 3, bytes_processed: 300, retry_count: 0 }] });
  } else if (request.method === 'GET' && url.pathname === '/api/v1/audit/page') {
    result = send({ events: [], next_before_log_index: null, sha256: 'fixture-audit-digest' });
  } else if (request.method === 'POST' && url.pathname === '/api/v1/federation/migrations/preflight') {
    let body = '';
    for await (const chunk of request) body += chunk;
    preflightPayload = JSON.parse(body || '{}');
    preflightRequests += 1;
    result = send({
      ready: true,
      source: { connected: true, cluster_name: 'source-es', version: '7.17.0', index: 'orders-source', index_exists: true, read_permission: true, errors: [] },
      target: { connected: true, cluster_name: 'target-es', version: '8.17.0', index: 'orders-target', index_exists: true, read_permission: true, write_permission: true, create_index_permission: false, errors: [] },
      mapping_differences: [{ path: 'properties.customer_id.type', source: 'keyword', target: 'text', kind: 'different' }],
      settings_differences: [{ path: 'number_of_replicas', source: '1', target: '0', kind: 'different' }],
    });
  } else if (request.method === 'POST' && url.pathname === '/api/v1/federation/migrations') {
    let body = '';
    for await (const chunk of request) body += chunk;
    migrationCreatePayload = JSON.parse(body || '{}');
    migrationCreateRequests += 1;
    migrations.push({
      ...migrationCreatePayload,
      state: 'planned', generation: 0, created_at_ms: Date.now(), updated_at_ms: Date.now(),
      source_task_id: null, remote_task_id: null, remote_task_state: null,
      remote_checkpoint: {}, verification_supported: true,
    });
    result = send({ success: true, message: 'migration committed' });
  } else if (request.method === 'POST' && url.pathname === `/api/v1/federation/migrations/${migration.migration_id}/verify`) {
    let body = '';
    for await (const chunk of request) body += chunk;
    const payload = JSON.parse(body || '{}');
    verificationRequests += 1;
    verificationAuthorized = request.headers.authorization === `Bearer ${token}`;
    verificationPageSize = payload.page_size;
    result = send(verification);
  } else {
    result = send({ error: `unexpected request ${request.method} ${url.pathname}` }, 404);
  }
  response.writeHead(result.status, result.headers); response.end(result.body);
});

await new Promise((resolve, reject) => server.listen(0, '127.0.0.1', error => error ? reject(error) : resolve()));
const base = `http://127.0.0.1:${server.address().port}`;
const profile = await mkdtemp(join(tmpdir(), 'dataspool-migration-browser-'));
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
  for (let attempt = 0; attempt < 100; attempt++) {
    try { activePort = (await readFile(activePortFile, 'utf8')).trim().split(/\s+/)[0]; break; }
    catch { if (chrome.exitCode !== null) throw new Error(`Chrome exited with ${chrome.exitCode}`); await delay(100); }
  }
  if (!activePort) throw new Error('Chrome DevTools did not become ready');
  const opened = await fetch(`http://127.0.0.1:${activePort}/json/new?${encodeURIComponent(`${base}/admin/migrations`)}`, { method: 'PUT' });
  if (!opened.ok) throw new Error(`Chrome could not open migration UI: HTTP ${opened.status}`);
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
  await command('Page.navigate', { url: `${base}/admin/migrations` });
  let loaded = false;
  for (let i = 0; i < 100; i++) {
    loaded = await evaluate("document.readyState === 'complete' && !!document.querySelector('#connect')").catch(() => false);
    if (loaded) break;
    await delay(100);
  }
  if (!loaded) throw new Error('Migration UI did not finish loading');
  await evaluate(`document.querySelector('#token').value=${JSON.stringify(token)};document.querySelector('#connect').click();true`);
  let connected = false;
  for (let i = 0; i < 100; i++) {
    const status = await evaluate("document.querySelector('#connection').textContent");
    if (status === 'Connected · operator API') { connected = true; break; }
    if (status === 'Connection failed') throw new Error(await evaluate("document.querySelector('#message').textContent"));
    await delay(100);
  }
  if (!connected) throw new Error('Migration UI did not authenticate and load the operator API');
  await evaluate("document.querySelector('[data-view]').click();true");
  let detailLoaded = false;
  for (let i = 0; i < 100; i++) {
    detailLoaded = await evaluate("document.querySelector('#detail').classList.contains('visible') && document.querySelector('#detail-progress').textContent.includes('source-shard-0') && document.querySelector('#detail-progress').textContent.includes('target-shard-0')");
    if (detailLoaded) break;
    await delay(100);
  }
  if (!detailLoaded) throw new Error(`Bilateral task progress was not rendered: ${await evaluate("document.querySelector('#detail-progress').textContent")}`);
  const idsRendered = await evaluate(`document.querySelector('#detail-remote').textContent.includes(${JSON.stringify(sourceTaskId)}) && document.querySelector('#detail-remote').textContent.includes(${JSON.stringify(targetTaskId)})`);
  if (!idsRendered) throw new Error('The UI did not render both persisted task IDs');
  const verifyReady = await evaluate("!document.querySelector('#verify-migration').disabled");
  if (!verifyReady) throw new Error('Completed document migration did not enable the verification action');
  await evaluate('window.confirm=()=>true;document.querySelector(\'#verify-migration\').click();true');
  let verified = false;
  for (let i = 0; i < 100; i++) {
    verified = await evaluate("(()=>{const root=document.querySelector('#detail-verification');return root.querySelector('[data-verification-state=\"consistent\"]')!==null&&['document-count','document-id-set','document-content'].every(key=>root.querySelector('[data-verification-check=\"'+key+'\"]')?.dataset.result==='passed')})()");
    if (verified) break;
    await delay(100);
  }
  if (!verified || verificationRequests !== 1 || !verificationAuthorized || verificationPageSize !== 1000) {
    throw new Error(`Data verification UI did not complete correctly (rendered=${verified}, requests=${verificationRequests}, auth=${verificationAuthorized}, pageSize=${verificationPageSize})`);
  }
  const exportReady = await evaluate("!document.querySelector('#export-report').disabled");
  if (!exportReady) throw new Error('A completed verification did not enable migration report export');
  await evaluate(`(()=>{window.__reportFilename=null;window.__reportBlobPromise=null;URL.createObjectURL=blob=>{window.__reportBlobPromise=blob.text();return 'blob:report-test';};URL.revokeObjectURL=()=>{};HTMLAnchorElement.prototype.click=function(){window.__reportFilename=this.download;};document.querySelector('#export-report').click();return true})()`);
  const exported = JSON.parse(await evaluate("window.__reportBlobPromise.then(text=>JSON.stringify({text,filename:window.__reportFilename}))"));
  const exportedReport = JSON.parse(exported.text);
  if (!exported.filename?.endsWith('-g4.json') || exportedReport.schema_version !== 1
      || exportedReport.migration.migration_id !== migration.migration_id
      || exportedReport.execution.source.docs_processed !== 3
      || exportedReport.execution.target.processed_records !== 3
      || exportedReport.verification.status !== 'consistent'
      || exportedReport.verification.report.count_matches !== true
      || !Array.isArray(exportedReport.audit.events)
      || exportedReport.security.credential_values_included !== false
      || exportedReport.security.secret_references_included !== false) {
    throw new Error(`Exported migration report omitted authoritative execution, verification or security data: ${exported.text}`);
  }

  await evaluate("document.querySelector('#new-migration').click();true");
  const wizard = {
    migrationId: 'browser-wizard-002', taskName: 'browser-wizard-copy', taskId: '550e8400-e29b-41d4-a716-446655440099',
    sourceUrl: 'https://source.example.test:9200', targetUrl: 'https://target.example.test:9200',
    sourceIndex: 'orders-source', targetIndex: 'orders-target',
  };
  await evaluate(`(()=>{
    const values=${JSON.stringify(wizard)};
    const set=(id,value)=>{const element=document.querySelector('#'+id);element.value=value;element.dispatchEvent(new Event('input',{bubbles:true}));element.dispatchEvent(new Event('change',{bubbles:true}));};
    set('migration-id',values.migrationId);set('task-name',values.taskName);set('task-id',values.taskId);
    set('source-cluster','source-cluster');set('target-cluster','target-cluster');
    set('source-url',values.sourceUrl);set('target-url',values.targetUrl);
    set('source-index',values.sourceIndex);set('target-index',values.targetIndex);
    set('source-batch','2');set('target-batch','2');
    set('source-credential-ref','ES_SOURCE_PASSWORD');set('source-username','elastic');
    set('target-credential-ref','ES_TARGET_API_KEY');set('capabilities','task-provisioning,distributed-commit');
    document.querySelector('#force-scroll').checked=true;
    return true;
  })()`);
  await evaluate("document.querySelector('#run-preflight').click();true");
  let preflightReady = false;
  for (let i = 0; i < 100; i++) {
    preflightReady = await evaluate("document.querySelector('#preflight-result').textContent.includes('Connectivity and access checks passed') && document.querySelector('#preflight-result').textContent.includes('properties.customer_id.type') && document.querySelector('#preflight-result').textContent.includes('number_of_replicas')");
    if (preflightReady) break;
    await delay(100);
  }
  if (!preflightReady || preflightRequests !== 1) throw new Error(`Migration wizard preflight did not render real endpoint and schema results (ready=${preflightReady}, requests=${preflightRequests})`);
  await evaluate("document.querySelector('#submit-create').click();true");
  let created = false;
  for (let i = 0; i < 100; i++) {
    created = await evaluate(`document.querySelector('#create-modal').classList.contains('visible')===false && !!document.querySelector('[data-view="${wizard.migrationId}"]')`);
    if (created) break;
    await delay(100);
  }
  const sourceConfig = JSON.parse(migrationCreatePayload?.source_config || '{}');
  const targetConfig = JSON.parse(migrationCreatePayload?.sink_config || '{}');
  const safeCredentials = sourceConfig.credential_ref === 'ES_SOURCE_PASSWORD' && sourceConfig.username === 'elastic'
    && targetConfig.credential_ref === 'ES_TARGET_API_KEY'
    && !('password' in sourceConfig) && !('api_key' in sourceConfig)
    && !('password' in targetConfig) && !('api_key' in targetConfig);
  if (!created || migrationCreateRequests !== 1 || !safeCredentials
      || migrationCreatePayload?.source_cluster !== 'source-cluster'
      || migrationCreatePayload?.target_cluster !== 'target-cluster'
      || migrationCreatePayload?.task_id !== wizard.taskId) {
    throw new Error(`Migration wizard did not commit the expected safe request (created=${created}, requests=${migrationCreateRequests}, safeCredentials=${safeCredentials}, payload=${JSON.stringify(migrationCreatePayload)})`);
  }
  console.log('PASS: Chrome authenticated and rendered SourceProducer and TargetReceiver checkpoints');
  console.log('PASS: completed migration exposed the verification action and displayed count, ID-set and content checks');
  console.log('PASS: exported JSON report contains bilateral execution, audit, verification and credential-exclusion metadata');
  console.log('PASS: migration wizard ran preflight, displayed mapping/settings differences, and committed the selected clusters');
  console.log('PASS: wizard persisted credential references only; no password or API key material entered the migration request');
} finally {
  socket?.close();
  chrome.kill('SIGTERM');
  await Promise.race([new Promise(resolve => chrome.once('exit', resolve)), delay(3000)]);
  await new Promise(resolve => server.close(resolve));
  await rm(profile, { recursive: true, force: true, maxRetries: 10, retryDelay: 100 });
}
