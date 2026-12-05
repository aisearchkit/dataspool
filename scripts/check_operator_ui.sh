#!/usr/bin/env bash
set -euo pipefail

pages=(web/console.html web/clusters.html web/workers.html web/validation.html web/audit.html web/settings.html web/migrations.html web/dlq.html web/trust-rotations.html)
for html in "${pages[@]}"; do
  tmp="$(mktemp --suffix=.js)"
  trap 'rm -f "$tmp"' EXIT
  python3 - "$html" "$tmp" <<'PY'
from pathlib import Path
import re
import sys
source = Path(sys.argv[1]).read_text()
scripts = re.findall(r'<script>(.*?)</script>', source, re.S)
if len(scripts) != 1:
    raise SystemExit(f"{sys.argv[1]}: expected exactly one inline script, found {len(scripts)}")
script = scripts[0]
Path(sys.argv[2]).write_text(script)
ids = set(re.findall(r'\bid="([^"]+)"', source))
refs = set(re.findall(r"\$\('([^']+)'\)", script))
missing = sorted(refs - ids)
if missing:
    raise SystemExit(f"{sys.argv[1]}: JavaScript references missing element IDs: {', '.join(missing)}")
PY
  node --check "$tmp"
  rm -f "$tmp"
  trap - EXIT
done

python3 - <<'PY'
from pathlib import Path
source = Path('web/trust-rotations.html').read_text()
assert "api('/api/v1/session')" in source, 'trust rotation UI must resolve the authenticated actor from the server'
assert 'X-Dataspool-Actor' not in source, 'trust rotation UI must not submit a caller-selected audit identity'
assert '/api/v1/federation/trust-rotations/' in source and '/recover' in source
PY

python3 - <<'PY'
from pathlib import Path
migration = Path('web/migrations.html').read_text()
assert 'id="detail-report"' in migration, 'migration monitor must render an execution summary'
assert 'openDetail(state.selected,false,true)' in migration, 'migration polling must refresh the selected audit timeline'
assert 'Task checkpoints show execution progress, not data parity' in migration, 'execution summary must distinguish task checkpoints from data parity verification'
assert 'id="verify-migration"' in migration and '/verify' in migration, 'migration monitor must expose the real source/target verification action'
assert 'id="export-report"' in migration and 'function exportMigrationReport()' in migration, 'migration monitor must export a machine-readable execution and verification report'
assert 'credential_values_included:false' in migration and 'secret_references_included:false' in migration, 'migration report must explicitly exclude credential material and secret references'
assert 'source_task_id: migration.source_task_id' in Path('src/admin/dlq.rs').read_text() or '"source_task_id": migration.source_task_id' in Path('src/admin/dlq.rs').read_text(), 'operator migration projection must expose the provisioned SourceProducer task ID'
assert '/api/v1/tasks/${encodeURIComponent(m.source_task_id)}/shards' in migration, 'migration monitor must load SourceProducer shard checkpoints'
assert 'DATASPOOL_SECRET_' in migration, 'migration wizard must retain server-side secret-reference guidance'
PY
