import { spawn } from 'node:child_process';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';

const [base, token, migrationId, sourceIndex, targetIndex, sourceTaskId, targetTaskId] = process.argv.slice(2);
if (!base || !token || !migrationId || !sourceIndex || !targetIndex || !sourceTaskId || !targetTaskId) {
  throw new Error('usage: verify_federated_migration_browser.mjs BASE TOKEN MIGRATION_ID SOURCE_INDEX TARGET_INDEX SOURCE_TASK_ID TARGET_TASK_ID');
}
const chromePath = process.env.CHROME_BIN || '/usr/bin/google-chrome';
const profile = await mkdtemp(join(tmpdir(), 'dataspool-live-migration-browser-'));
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
  for (let i = 0; i < 120; i++) {
    loaded = await evaluate("document.readyState === 'complete' && !!document.querySelector('#connect')").catch(() => false);
    if (loaded) break;
    await delay(100);
  }
  if (!loaded) throw new Error('Migration UI did not finish loading');
  await evaluate(`document.querySelector('#token').value=${JSON.stringify(token)};document.querySelector('#connect').click();true`);
  let connected = false;
  for (let i = 0; i < 120; i++) {
    const status = await evaluate("document.querySelector('#connection').textContent");
    if (status === 'Connected · operator API') { connected = true; break; }
    if (status === 'Connection failed') throw new Error(await evaluate("document.querySelector('#message').textContent"));
    await delay(150);
  }
  if (!connected) throw new Error('Migration UI did not authenticate against the live Dataspool API');
  const inspect = await evaluate(`(()=>{const button=Array.from(document.querySelectorAll('[data-view]')).find(item=>item.dataset.view===${JSON.stringify(migrationId)});if(!button)return false;button.click();return true})()`);
  if (!inspect) throw new Error(`Migration ${migrationId} was not present in the live operator list`);
  let detailLoaded = false;
  for (let i = 0; i < 120; i++) {
    detailLoaded = await evaluate("document.querySelector('#detail').classList.contains('visible') && document.querySelector('#detail-remote').textContent.includes('SourceProducer task ID') && document.querySelector('#detail-progress').textContent.includes('SOURCEPRODUCER') && document.querySelector('#detail-progress').textContent.includes('TARGETRECEIVER')");
    if (detailLoaded) break;
    await delay(150);
  }
  if (!detailLoaded) throw new Error(`Bilateral execution details did not load: ${await evaluate("document.querySelector('#detail-progress').textContent")}`);
  const taskIdsRendered = await evaluate(`document.querySelector('#detail-remote').textContent.includes(${JSON.stringify(sourceTaskId)}) && document.querySelector('#detail-remote').textContent.includes(${JSON.stringify(targetTaskId)})`);
  if (!taskIdsRendered) throw new Error('The live migration monitor did not render both persisted task IDs');
  const ready = await evaluate("!document.querySelector('#verify-migration').disabled");
  if (!ready) throw new Error('The completed live migration did not enable data verification');
  await evaluate('window.confirm=()=>true;document.querySelector(\'#verify-migration\').click();true');
  let result;
  for (let i = 0; i < 300; i++) {
    result = await evaluate("document.querySelector('#detail-verification').innerText");
    if (result.includes('CONSISTENT') || result.includes('Verification failed:')) break;
    await delay(200);
  }
  if (!result?.includes('CONSISTENT')) throw new Error(`Live data verification did not pass: ${result}`);
  const assertions = await evaluate(`JSON.stringify({
    sourceIndex: document.querySelector('#detail-verification').innerText.includes(${JSON.stringify(sourceIndex)}),
    targetIndex: document.querySelector('#detail-verification').innerText.includes(${JSON.stringify(targetIndex)}),
    count: document.querySelector('#detail-verification').innerText.includes('5'),
    ids: document.querySelector('#detail-verification').innerText.includes('Document ID set') && document.querySelector('#detail-verification').innerText.includes('completed'),
    content: document.querySelector('#detail-verification').innerText.includes('Document content')
  })`);
  const checks = JSON.parse(assertions);
  if (Object.values(checks).some(value => !value)) throw new Error(`Live browser verification report is incomplete: ${assertions}`);
  console.log(`PASS: Chrome authenticated against live Dataspool API and inspected ${migrationId}`);
  console.log(`PASS: SourceProducer and TargetReceiver checkpoints were rendered for ${sourceIndex} → ${targetIndex}`);
  console.log('PASS: browser-triggered full Elasticsearch verification matched document count, ID set and content');
} finally {
  socket?.close();
  chrome.kill('SIGTERM');
  await Promise.race([new Promise(resolve => chrome.once('exit', resolve)), delay(3000)]);
  await rm(profile, { recursive: true, force: true, maxRetries: 10, retryDelay: 100 });
}
