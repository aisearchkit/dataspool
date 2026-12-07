import { spawn } from 'node:child_process';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';

const [base, token, migrationId, sourceCluster, targetCluster, sourceUrl, targetUrl, sourceIndex, targetIndex, taskId] = process.argv.slice(2);
if ([base, token, migrationId, sourceCluster, targetCluster, sourceUrl, targetUrl, sourceIndex, targetIndex, taskId].some(value => !value)) {
  throw new Error('usage: create_federated_migration_browser.mjs BASE TOKEN MIGRATION_ID SOURCE_CLUSTER TARGET_CLUSTER SOURCE_URL TARGET_URL SOURCE_INDEX TARGET_INDEX TASK_ID');
}

const chromePath = process.env.CHROME_BIN || '/usr/bin/google-chrome';
const profile = await mkdtemp(join(tmpdir(), 'dataspool-migration-create-browser-'));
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
  await evaluate("document.querySelector('#new-migration').click();true");
  const clusters = await evaluate(`Array.from(document.querySelectorAll('#source-cluster option')).map(option=>option.value)`);
  if (!clusters.includes(sourceCluster) || !clusters.includes(targetCluster)) {
    throw new Error(`The live cluster registry did not populate both wizard choices: ${JSON.stringify(clusters)}`);
  }
  let modalOpen = false;
  for (let i = 0; i < 50; i++) {
    modalOpen = await evaluate("document.querySelector('#create-modal').classList.contains('visible')");
    if (modalOpen) break;
    await delay(100);
  }
  if (!modalOpen) throw new Error('Migration wizard did not open');
  const credentialFieldsReset = await evaluate("['source-credential-ref','target-credential-ref','source-username','target-username'].every(id=>document.querySelector('#'+id).value==='')");
  if (!credentialFieldsReset) throw new Error('A newly opened migration wizard retained credential metadata from an earlier draft');
  await evaluate(`(()=>{
    const set=(id,value)=>{const element=document.querySelector('#'+id);element.value=value;element.dispatchEvent(new Event('input',{bubbles:true}));element.dispatchEvent(new Event('change',{bubbles:true}));};
    set('migration-id',${JSON.stringify(migrationId)});
    set('task-name','live-elasticsearch-federation');
    set('task-id',${JSON.stringify(taskId)});
    set('source-cluster',${JSON.stringify(sourceCluster)});
    set('target-cluster',${JSON.stringify(targetCluster)});
    set('source-url',${JSON.stringify(sourceUrl)});
    set('target-url',${JSON.stringify(targetUrl)});
    set('source-index',${JSON.stringify(sourceIndex)});
    set('target-index',${JSON.stringify(targetIndex)});
    set('source-batch','2');set('target-batch','2');
    set('capabilities','task-provisioning,distributed-commit');
    set('retry-budget','2');
    document.querySelector('#source-verify').checked=false;
    document.querySelector('#target-verify').checked=false;
    document.querySelector('#force-scroll').checked=true;
    return true;
  })()`);
  await evaluate("document.querySelector('#run-preflight').click();true");
  let preflightRendered = false;
  for (let i = 0; i < 240; i++) {
    preflightRendered = await evaluate(`(()=>{const text=document.querySelector('#preflight-result').innerText;return text.includes('SOURCE')&&text.includes('TARGET')&&text.includes('Connected')&&(text.match(/Index exists/g)||[]).length===2&&text.includes('Mapping differences')&&text.includes('Settings differences')})()`);
    if (preflightRendered) break;
    const message = await evaluate("document.querySelector('#message').textContent");
    if (message.startsWith('Preflight failed:')) throw new Error(message);
    await delay(150);
  }
  if (!preflightRendered) throw new Error(`Live Elasticsearch preflight did not render both endpoint, index and schema checks: ${await evaluate("document.querySelector('#preflight-result').innerText")}`);
  const preflightSafety = await evaluate("!document.querySelector('#preflight-result').innerText.includes('DATASPOOL_SECRET_') && ['source-credential-ref','target-credential-ref','source-username','target-username'].every(id=>document.querySelector('#'+id).value==='')");
  if (!preflightSafety) throw new Error('Preflight exposed or retained credential material');
  await evaluate("document.querySelector('#source-batch').value='3';document.querySelector('#submit-create').click();true");
  const stalePreflightBlocked = await evaluate("document.querySelector('#create-modal').classList.contains('visible') && document.querySelector('#message').textContent.includes('Configuration changed after preflight')");
  if (!stalePreflightBlocked) throw new Error('Wizard allowed migration creation after the preflighted execution configuration changed');
  await evaluate("document.querySelector('#source-batch').value='2';document.querySelector('#run-preflight').click();true");
  let refreshedPreflight = false;
  for (let i = 0; i < 240; i++) {
    refreshedPreflight = await evaluate("document.querySelector('#preflight-result').innerText.includes('Preflight ·') && document.querySelector('#preflight-result').innerText.includes('SOURCE') && document.querySelector('#preflight-result').innerText.includes('TARGET')");
    if (refreshedPreflight) break;
    const message = await evaluate("document.querySelector('#message').textContent");
    if (message.startsWith('Preflight failed:')) throw new Error(message);
    await delay(150);
  }
  if (!refreshedPreflight) throw new Error(`Wizard did not refresh preflight after the execution configuration was changed: message=${await evaluate("document.querySelector('#message').textContent")}; result=${await evaluate("document.querySelector('#preflight-result').innerText")}`);
  const preflightAcknowledged = await evaluate("(()=>{window.__preflightOverrideMessage='';window.confirm=message=>{window.__preflightOverrideMessage=message;return true;};document.querySelector('#submit-create').click();return window.__preflightOverrideMessage.includes('could not confirm all required access checks');})()");
  if (!preflightAcknowledged) throw new Error('Wizard did not require explicit acknowledgement for unconfirmed preflight permissions');
  let created = false;
  for (let i = 0; i < 120; i++) {
    created = await evaluate(`document.querySelector('#create-modal').classList.contains('visible')===false && !!document.querySelector('[data-view="${migrationId}"]')`);
    if (created) break;
    const message = await evaluate("document.querySelector('#message').textContent");
    if (message.startsWith('Could not create migration:')) throw new Error(message);
    await delay(150);
  }
  if (!created) throw new Error(`Migration wizard did not commit ${migrationId}: ${await evaluate("document.querySelector('#message').textContent")}`);

  await evaluate(`(()=>{window.confirm=()=>true;const row=document.querySelector('[data-view="${migrationId}"]').closest('tr');const start=row?.querySelector('[data-action="preparing"]');if(!start)throw new Error('Planned migration did not expose the Start action');start.click();return true})()`);
  let started = false;
  for (let i = 0; i < 120; i++) {
    started = await evaluate(`document.querySelector('[data-view="${migrationId}"]')?.closest('tr')?.querySelector('.state.preparing')!==null`);
    if (started) break;
    const message = await evaluate("document.querySelector('#message').textContent");
    if (message.startsWith('Operation rejected:')) throw new Error(message);
    await delay(150);
  }
  if (!started) throw new Error(`The live migration Start action did not commit Preparing: ${await evaluate("document.querySelector('#message').textContent")}`);
  console.log(`PASS: Chrome created ${migrationId} through the live migration wizard and authenticated Raft API`);
  console.log('PASS: live browser preflight inspected both Elasticsearch endpoints, indexes, mappings and settings');
  console.log('PASS: migration creation rejected stale preflight after an execution setting changed');
  console.log('PASS: wizard required a fresh preflight and explicit acknowledgement for unconfirmed target permissions');
  console.log('PASS: a fresh wizard cleared credential references and usernames before preflight');
  console.log('PASS: Start action committed the Planned → Preparing transition through the live operator API');
  console.log(`PASS: source=${sourceCluster}/${sourceIndex}, target=${targetCluster}/${targetIndex}, task_id=${taskId}`);
} finally {
  socket?.close();
  chrome.kill('SIGTERM');
  await Promise.race([new Promise(resolve => chrome.once('exit', resolve)), delay(3000)]);
  await rm(profile, { recursive: true, force: true, maxRetries: 10, retryDelay: 100 });
}
