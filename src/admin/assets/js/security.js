// =========================================================================
// SpectraGQL Security & Zero-Trust Workbench (/admin/security)
// =========================================================================

let secSummary = null;
let secTokens = [];
let secApps = [];
let secRoutes = null;
let secSchema = null;

function esc(str) {
  return (str || '').toString()
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;');
}

function getSecAdminToken() {
  return localStorage.getItem('spectra_admin_token') || sessionStorage.getItem('spectra_admin_token') || '';
}

function getSecAuthHeaders(extra = {}) {
  const headers = Object.assign({}, extra);
  const tok = getSecAdminToken();
  if (tok) {
    headers['Authorization'] = 'Bearer ' + tok;
    headers['x-spectra-admin-token'] = tok;
  }
  return headers;
}

function showSecToast(msg, type = 'info') {
  const el = document.getElementById('sec-toast');
  if (!el) return;
  el.innerText = msg;
  el.style.display = 'block';
  if (type === 'success') {
    el.style.background = '#1b4729';
    el.style.color = '#3fb950';
    el.style.border = '1px solid #3fb950';
  } else if (type === 'error') {
    el.style.background = '#4e1c1c';
    el.style.color = '#f85149';
    el.style.border = '1px solid #f85149';
  } else {
    el.style.background = '#1b2d47';
    el.style.color = '#58a6ff';
    el.style.border = '1px solid #58a6ff';
  }
  clearTimeout(el._timer);
  el._timer = setTimeout(() => { el.style.display = 'none'; }, 3500);
}

// -------------------------------------------------------------------------
// Accessible Tab Switching with hash sync & find-in-page beforematch support
// -------------------------------------------------------------------------
function activateSecTab(tabName, updateHash = true) {
  const valid = ['tokens', 'rbac', 'upstreams', 'identity'];
  const target = valid.includes(tabName) ? tabName : 'tokens';

  document.querySelectorAll('.sec-tablist [role="tab"]').forEach(btn => {
    const isSelected = btn.dataset.tab === target;
    btn.setAttribute('aria-selected', isSelected ? 'true' : 'false');
    if (isSelected) {
      btn.scrollIntoView({ block: 'nearest', inline: 'nearest' });
    }
  });

  valid.forEach(name => {
    const panel = document.getElementById('panel-' + name);
    if (!panel) return;
    if (name === target) {
      panel.removeAttribute('hidden');
    } else {
      panel.hidden = 'until-found';
    }
  });

  if (updateHash && window.location.hash !== '#' + target) {
    history.replaceState(null, '', '#' + target);
  }
}

function initSecTabs() {
  const tabs = Array.from(document.querySelectorAll('.sec-tablist [role="tab"]'));
  tabs.forEach((tab, idx) => {
    tab.addEventListener('click', () => activateSecTab(tab.dataset.tab, true));
    tab.addEventListener('keydown', (e) => {
      if (e.key === 'ArrowRight' || e.key === 'ArrowLeft' || e.key === 'Home' || e.key === 'End') {
        e.preventDefault();
        let nextIdx = idx;
        if (e.key === 'ArrowRight') nextIdx = (idx + 1) % tabs.length;
        else if (e.key === 'ArrowLeft') nextIdx = (idx - 1 + tabs.length) % tabs.length;
        else if (e.key === 'Home') nextIdx = 0;
        else if (e.key === 'End') nextIdx = tabs.length - 1;
        tabs[nextIdx].focus();
        activateSecTab(tabs[nextIdx].dataset.tab, true);
      }
    });
  });

  // Sync tab selection when browser find-in-page reveals a hidden="until-found" panel
  document.querySelectorAll('[role="tabpanel"]').forEach(panel => {
    panel.addEventListener('beforematch', () => {
      const name = panel.id.replace('panel-', '');
      activateSecTab(name, true);
    });
  });

  const hash = (window.location.hash || '').replace(/^#/, '').split('?')[0];
  if (hash) activateSecTab(hash, false);
}

// -------------------------------------------------------------------------
// Data Loading
// -------------------------------------------------------------------------
async function refreshSecurityWorkbench() {
  try {
    const headers = getSecAuthHeaders();
    const [secRes, tokRes, statusRes, routesRes, schemaRes] = await Promise.all([
      fetch('/admin/api/v1/security', { headers }),
      fetch('/admin/api/v1/tokens', { headers }),
      fetch('/admin/api/v1/status', { headers }),
      fetch('/admin/api/v1/routes', { headers }),
      fetch('/admin/api/v1/schema', { headers }),
    ]);

    if (secRes.ok) secSummary = await secRes.json();
    if (tokRes.ok) secTokens = await tokRes.json();
    if (statusRes.ok) {
      const st = await statusRes.json();
      secApps = Array.isArray(st.apps) ? st.apps : [];
    }
    if (routesRes.ok) secRoutes = await routesRes.json();
    if (schemaRes.ok) secSchema = await schemaRes.json();

    renderSecKpis();
    populateSecTokenFormOptions();
    renderSecTokensTable();
    renderSecRbac();
    renderSecPools();
    renderSecIdentity();
  } catch (err) {
    showSecToast('Failed to load security telemetry: ' + err.message, 'error');
  }
}

function renderSecKpis() {
  if (!secSummary) return;
  const activeCount = secSummary.active_service_tokens_count || 0;
  const totalCount = secSummary.total_service_tokens_count || 0;

  const kpiTok = document.getElementById('kpi-sec-tokens');
  if (kpiTok) kpiTok.innerText = `${activeCount} / ${totalCount}`;
  const kpiStore = document.getElementById('kpi-sec-store');
  if (kpiStore) kpiStore.innerText = `ConfigStore: ${(secSummary.config_store_backend || 'none').toUpperCase()}`;

  const badgeTok = document.getElementById('tab-badge-tokens');
  if (badgeTok) badgeTok.innerText = activeCount;

  const rbacList = secSummary.rbac_interceptors || [];
  const badgeRbac = document.getElementById('tab-badge-rbac');
  if (badgeRbac) badgeRbac.innerText = rbacList.length;

  const kpiRbac = document.getElementById('kpi-sec-rbac-mode');
  const kpiRbacMeta = document.getElementById('kpi-sec-rbac-meta');
  if (rbacList.length === 0) {
    if (kpiRbac) kpiRbac.innerText = 'Not Configured';
    if (kpiRbacMeta) kpiRbacMeta.innerText = 'No RBAC interceptors active';
  } else {
    const primary = rbacList[0];
    if (kpiRbac) kpiRbac.innerText = primary.mutations_default.toUpperCase();
    if (kpiRbacMeta) kpiRbacMeta.innerText = `${rbacList.length} guard(s) • Global: ${(secSummary.global_interceptors || []).join(', ') || 'none'}`;
  }

  const pools = secSummary.upstream_pools || [];
  const protectedPools = pools.filter(p => p.access && p.access.policy !== 'PassAll').length;
  const badgePools = document.getElementById('tab-badge-upstreams');
  if (badgePools) badgePools.innerText = `${protectedPools}/${pools.length}`;
  const kpiPools = document.getElementById('kpi-sec-pools');
  if (kpiPools) kpiPools.innerText = `${protectedPools} / ${pools.length}`;

  const kpiAdmin = document.getElementById('kpi-sec-admin-auth');
  if (kpiAdmin) {
    kpiAdmin.innerText = secSummary.admin_auth_required ? 'ENFORCED' : 'OPEN / DEV';
    kpiAdmin.style.color = secSummary.admin_auth_required ? 'var(--accent-green)' : 'var(--accent-amber)';
  }
}

// -------------------------------------------------------------------------
// Tab 1: 3D-Scoped Service Tokens
// -------------------------------------------------------------------------
function toggleCreateTokenForm(force) {
  const body = document.getElementById('sec-create-token-body');
  if (!body) return;
  const show = typeof force === 'boolean' ? force : (body.style.display === 'none');
  body.style.display = show ? 'block' : 'none';
  if (show) document.getElementById('sec-token-name')?.focus();
}

function clearCheckboxes(selector) {
  document.querySelectorAll(`${selector} input[type="checkbox"]`).forEach(cb => { cb.checked = false; });
}

function setCheckboxes(selector, checked) {
  document.querySelectorAll(`${selector} input[type="checkbox"]`).forEach(cb => { cb.checked = checked; });
}

function populateSecTokenFormOptions() {
  const appSelect = document.getElementById('sec-token-app');
  if (appSelect) {
    const cur = appSelect.value;
    let html = '<option value="">All Applications (*)</option>';
    for (const app of secApps) {
      const id = typeof app === 'string' ? app : app.id;
      const label = (typeof app === 'object' && app.name) ? `${app.name} (${id})` : id;
      html += `<option value="${esc(id)}">${esc(label)}</option>`;
    }
    appSelect.innerHTML = html;
    if (cur) appSelect.value = cur;
  }

  const upstreamsEl = document.getElementById('sec-token-upstreams');
  if (upstreamsEl) {
    const pools = (secSummary && secSummary.upstream_pools) ? secSummary.upstream_pools : [];
    if (pools.length === 0) {
      upstreamsEl.innerHTML = '<span style="color: var(--text-muted);">No upstream pools detected (defaults to `*`)</span>';
    } else {
      upstreamsEl.innerHTML = pools.map(p => `
        <label style="display: flex; align-items: center; gap: 6px; cursor: pointer;">
          <input type="checkbox" value="${esc(p.name)}" class="sec-up-check">
          <span class="mono">${esc(p.name)}</span>
        </label>
      `).join('');
    }
  }

  const opsEl = document.getElementById('sec-token-ops');
  if (opsEl) {
    const ops = new Set();
    if (secRoutes && secRoutes.routes) {
      for (const r of secRoutes.routes) if (r.operation) ops.add(r.operation);
    }
    if (secSchema && secSchema.mutations) {
      for (const m of secSchema.mutations) if (m.field_name) ops.add(m.field_name);
    }
    if (ops.size === 0) {
      opsEl.innerHTML = '<span style="color: var(--text-muted);">No schema operations detected (defaults to `*`)</span>';
    } else {
      opsEl.innerHTML = Array.from(ops).sort().map(op => `
        <label style="display: flex; align-items: center; gap: 6px; cursor: pointer;">
          <input type="checkbox" value="${esc(op)}" class="sec-op-check">
          <span class="mono">${esc(op)}</span>
        </label>
      `).join('');
    }
  }
}

function renderSecTokensTable() {
  const tbody = document.getElementById('sec-tokens-tbody');
  if (!tbody) return;
  const q = (document.getElementById('sec-tokens-search')?.value || '').trim().toLowerCase();

  const filtered = (secTokens || []).filter(t => {
    if (!q) return true;
    return (t.name || '').toLowerCase().includes(q)
      || (t.id || '').toLowerCase().includes(q)
      || (t.app_id || '').toLowerCase().includes(q)
      || (t.allowed_upstreams || []).some(u => u.toLowerCase().includes(q))
      || (t.allowed_operations || []).some(op => op.toLowerCase().includes(q));
  });

  if (filtered.length === 0) {
    tbody.innerHTML = `<tr><td colspan="7" style="text-align: center; color: var(--text-muted); padding: 32px;">No service tokens match. Click <strong>+ New Token</strong> above to generate one.</td></tr>`;
    return;
  }

  tbody.innerHTML = filtered.map(t => {
    const appBadge = t.app_id
      ? `<span class="pill pill-purple">${esc(t.app_id)}</span>`
      : `<span class="pill pill-muted">All (*)</span>`;

    const upBadges = (t.allowed_upstreams && t.allowed_upstreams.length > 0)
      ? t.allowed_upstreams.map(u => `<span class="pill pill-cyan mono">${esc(u)}</span>`).join(' ')
      : `<span class="pill pill-muted">All (*)</span>`;

    const opBadges = (t.allowed_operations && t.allowed_operations.length > 0)
      ? t.allowed_operations.map(op => `<span class="pill ${op === '*' ? 'pill-amber' : 'pill-muted'} mono">${esc(op)}</span>`).join(' ')
      : `<span class="pill pill-muted">None</span>`;

    const statusBadge = t.revoked
      ? `<span class="pill pill-red">REVOKED</span>`
      : `<span class="pill pill-green">ACTIVE</span>`;

    const revokeBtn = !t.revoked
      ? `<button type="button" class="btn btn-sm btn-danger" onclick="secRevokeToken('${esc(t.id)}', '${esc(t.name)}')">Revoke</button>`
      : '';

    return `
      <tr style="${t.revoked ? 'opacity: 0.6;' : ''}">
        <td data-label="Token">
          <div style="font-weight: 600; color: var(--text-bright);">${esc(t.name)}</div>
          <div class="mono" style="font-size: 11px; color: var(--text-muted);">${esc(t.id)}</div>
        </td>
        <td data-label="App Scope">${appBadge}</td>
        <td data-label="Upstream Scope"><div style="display: flex; gap: 4px; flex-wrap: wrap;">${upBadges}</div></td>
        <td data-label="Operations"><div style="display: flex; gap: 4px; flex-wrap: wrap; max-width: 280px;">${opBadges}</div></td>
        <td data-label="Prefix"><code class="mono">${esc(t.masked_secret)}</code></td>
        <td data-label="Status">${statusBadge}</td>
        <td data-label="Actions" style="text-align: right; white-space: nowrap;">
          <div style="display: flex; gap: 6px; justify-content: flex-end;">
            ${revokeBtn}
            <button type="button" class="btn btn-sm" onclick="secDeleteToken('${esc(t.id)}', '${esc(t.name)}')">Delete</button>
          </div>
        </td>
      </tr>
    `;
  }).join('');
}

async function submitSecCreateToken(e) {
  e.preventDefault();
  const name = document.getElementById('sec-token-name')?.value.trim() || '';
  if (!name) return;

  const appVal = document.getElementById('sec-token-app')?.value.trim() || '';
  const app_id = appVal || null;
  const allowed_upstreams = Array.from(document.querySelectorAll('#sec-token-upstreams input.sec-up-check:checked')).map(c => c.value);
  const checkedOps = Array.from(document.querySelectorAll('#sec-token-ops input.sec-op-check:checked')).map(c => c.value);
  const allowed_operations = checkedOps.length > 0 ? checkedOps : ['*'];

  const btn = document.getElementById('btn-sec-submit-token');
  if (btn) { btn.disabled = true; btn.innerText = 'Generating...'; }

  try {
    const resp = await fetch('/admin/api/v1/tokens', {
      method: 'POST',
      headers: getSecAuthHeaders({ 'Content-Type': 'application/json' }),
      body: JSON.stringify({ name, app_id, allowed_upstreams, allowed_operations }),
    });
    const data = await resp.json().catch(() => ({}));
    if (!resp.ok) {
      showSecToast(`Token creation failed: ${data.message || resp.statusText}`, 'error');
      return;
    }

    const banner = document.getElementById('sec-token-created-banner');
    const secretEl = document.getElementById('sec-created-secret');
    if (banner && secretEl) {
      secretEl.value = data.secret || '';
      banner.style.display = 'flex';
    }
    document.getElementById('sec-create-token-form')?.reset();
    toggleCreateTokenForm(false);
    const persistMsg = data.persisted ? ` (persisted v#${data.config_version || '?'})` : ' (in-memory)';
    showSecToast(`Token "${name}" created${persistMsg}`, 'success');
    await refreshSecurityWorkbench();
  } catch (err) {
    showSecToast('Network error: ' + err.message, 'error');
  } finally {
    if (btn) { btn.disabled = false; btn.innerText = '🔑 Generate & Persist Token'; }
  }
}

function copySecCreatedSecret() {
  const input = document.getElementById('sec-created-secret');
  if (!input || !input.value) return;
  navigator.clipboard.writeText(input.value).then(() => showSecToast('Secret copied to clipboard', 'success'));
}

function dismissSecCreatedBanner() {
  const b = document.getElementById('sec-token-created-banner');
  if (b) b.style.display = 'none';
}

async function secRevokeToken(id, name) {
  if (!confirm(`Instantly revoke service token "${name}"?`)) return;
  const resp = await fetch(`/admin/api/v1/tokens/${encodeURIComponent(id)}/revoke`, {
    method: 'POST',
    headers: getSecAuthHeaders(),
  });
  if (resp.ok) {
    showSecToast(`Token "${name}" revoked`, 'success');
    await refreshSecurityWorkbench();
  } else {
    const err = await resp.json().catch(() => ({}));
    showSecToast(`Revoke failed: ${err.message || resp.statusText}`, 'error');
  }
}

async function secDeleteToken(id, name) {
  if (!confirm(`Permanently delete service token "${name}"?`)) return;
  const resp = await fetch(`/admin/api/v1/tokens/${encodeURIComponent(id)}`, {
    method: 'DELETE',
    headers: getSecAuthHeaders(),
  });
  if (resp.ok) {
    showSecToast(`Token "${name}" deleted`, 'info');
    await refreshSecurityWorkbench();
  } else {
    const err = await resp.json().catch(() => ({}));
    showSecToast(`Delete failed: ${err.message || resp.statusText}`, 'error');
  }
}

// -------------------------------------------------------------------------
// Tab 2: RBAC Role Matrix
// -------------------------------------------------------------------------
function renderSecRbac() {
  const container = document.getElementById('sec-rbac-container');
  const warnBanner = document.getElementById('sec-rbac-audit-warning');
  if (!container || !secSummary) return;

  const rbacList = secSummary.rbac_interceptors || [];
  const hasAudit = rbacList.some(r => r.mutations_default === 'audit_only');
  if (warnBanner) warnBanner.style.display = hasAudit ? 'flex' : 'none';

  if (rbacList.length === 0) {
    container.innerHTML = `
      <div class="card"><div class="card-body" style="color: var(--text-muted); padding: 28px; text-align: center;">
        No <code>type = "rbac"</code> or <code>type = "auth"</code> interceptors are currently configured in <code>spectra.toml</code>.
      </div></div>
    `;
    return;
  }

  container.innerHTML = rbacList.map(r => {
    const mutPill = r.mutations_default === 'deny_unlisted' ? 'pill-green'
      : r.mutations_default === 'audit_only' ? 'pill-amber' : 'pill-muted';
    const qryPill = r.queries_default === 'deny_unlisted' ? 'pill-green'
      : r.queries_default === 'allow_authenticated' ? 'pill-cyan' : 'pill-muted';

    const roleEntries = Object.entries(r.roles || {}).sort((a, b) => a[0].localeCompare(b[0]));
    const rowsHtml = roleEntries.length === 0
      ? `<tr><td colspan="2" style="color: var(--text-muted); text-align: center; padding: 18px;">No role grants defined</td></tr>`
      : roleEntries.map(([role, ops]) => `
          <tr>
            <td data-label="Role"><span class="pill pill-purple mono">${esc(role)}</span></td>
            <td data-label="Permitted Operations">
              <div style="display: flex; gap: 5px; flex-wrap: wrap;">
                ${ops.map(op => `<span class="pill ${op === '*' ? 'pill-cyan' : 'pill-muted'} mono">${esc(op)}</span>`).join('')}
              </div>
            </td>
          </tr>
        `).join('');

    const publicOps = (r.unauthenticated_ops || []).length > 0
      ? r.unauthenticated_ops.map(op => `<span class="pill pill-green mono">${esc(op)}</span>`).join(' ')
      : '<span style="color: var(--text-muted); font-size: 12px;">None</span>';

    return `
      <div class="card">
        <div class="card-header">
          <div>
            <div class="card-title mono">[interceptors.${esc(r.name)}]</div>
            <div class="card-subtitle">Provider: <strong>${esc(r.provider_type.toUpperCase())}</strong></div>
          </div>
          <div style="display: flex; gap: 8px; flex-wrap: wrap;">
            <span class="pill ${mutPill}">Mutations: ${esc(r.mutations_default)}</span>
            <span class="pill ${qryPill}">Queries: ${esc(r.queries_default)}</span>
          </div>
        </div>
        <div class="card-body" style="display: flex; flex-direction: column; gap: 14px;">
          <div>
            <div style="font-size: 11.5px; font-weight: 600; color: var(--text-muted); text-transform: uppercase; margin-bottom: 6px;">Public / Unauthenticated Operations</div>
            <div style="display: flex; gap: 5px; flex-wrap: wrap;">${publicOps}</div>
          </div>
          <div tabindex="0" role="region" aria-label="Role grants for ${esc(r.name)}" class="table-wrapper">
            <table>
              <thead>
                <tr>
                  <th style="width: 220px;">Role</th>
                  <th>Permitted Operations</th>
                </tr>
              </thead>
              <tbody>${rowsHtml}</tbody>
            </table>
          </div>
        </div>
      </div>
    `;
  }).join('');
}

// -------------------------------------------------------------------------
// Tab 3: Upstream Zero-Trust Pools
// -------------------------------------------------------------------------
function renderSecPools() {
  const grid = document.getElementById('sec-pools-grid');
  if (!grid || !secSummary) return;

  const q = (document.getElementById('sec-pools-search')?.value || '').trim().toLowerCase();
  const pools = (secSummary.upstream_pools || []).filter(p => {
    if (!q) return true;
    const accessStr = p.access ? JSON.stringify(p.access).toLowerCase() : '';
    return p.name.toLowerCase().includes(q) || p.algorithm.toLowerCase().includes(q) || accessStr.includes(q);
  });

  if (pools.length === 0) {
    grid.innerHTML = '<div style="color: var(--text-muted);">No matching upstream pools found.</div>';
    return;
  }

  grid.innerHTML = pools.map(p => {
    const a = p.access;
    const isProtected = a && (a.policy !== 'PassAll' || a.require_auth || (a.allowed_cidrs && a.allowed_cidrs.length > 0) || (a.allowed_roles && a.allowed_roles.length > 0));
    const statusPill = !isProtected
      ? `<span class="pill pill-muted">Open (Zero-Cost Bypass)</span>`
      : a.policy === 'DenyAll'
        ? `<span class="pill pill-red">🔒 DENY ALL</span>`
        : a.policy === 'AuditOnly'
          ? `<span class="pill pill-amber">👁️ AUDIT ONLY</span>`
          : `<span class="pill pill-green">🛡️ ZERO-TRUST (${esc(a.policy)})</span>`;

    const backendsHtml = (p.backends && p.backends.length > 0)
      ? p.backends.map(b => `<span class="pill pill-muted mono">${esc(b)}</span>`).join(' ')
      : (p.shards && p.shards.length > 0)
        ? p.shards.map(s => `<span class="pill pill-purple mono">shard: ${esc(s)}</span>`).join(' ')
        : '<span style="color: var(--text-muted); font-size: 12px;">No resolved backends</span>';

    const rulesHtml = isProtected ? `
      <div style="display: flex; flex-direction: column; gap: 6px; font-size: 12px; border-top: 1px solid var(--border-muted); padding-top: 10px;">
        <div><strong>Auth Required:</strong> ${a.require_auth ? '<span style="color: var(--accent-green);">Yes</span>' : 'Policy-dependent'}</div>
        <div><strong>Allowed Roles:</strong> ${(a.allowed_roles && a.allowed_roles.length > 0) ? a.allowed_roles.map(r => `<span class="pill pill-purple mono">${esc(r)}</span>`).join(' ') : '<span style="color: var(--text-muted);">Any authenticated</span>'}</div>
        <div><strong>Allowed CIDRs:</strong> ${(a.allowed_cidrs && a.allowed_cidrs.length > 0) ? a.allowed_cidrs.map(c => `<span class="pill pill-cyan mono">${esc(c)}</span>`).join(' ') : '<span style="color: var(--text-muted);">Any IP</span>'}</div>
      </div>
    ` : `
      <div style="font-size: 12px; color: var(--text-muted); border-top: 1px solid var(--border-muted); padding-top: 8px;">
        No <code>[upstreams.${esc(p.name)}.access]</code> block configured.
      </div>
    `;

    return `
      <div class="pool-card">
        <div style="display: flex; justify-content: space-between; align-items: center; gap: 8px; flex-wrap: wrap;">
          <div style="display: flex; align-items: center; gap: 8px;">
            <strong class="mono" style="font-size: 14px; color: var(--text-bright);">${esc(p.name)}</strong>
            <span class="pill pill-muted">${esc(p.algorithm)}</span>
          </div>
          ${statusPill}
        </div>
        <div style="display: flex; gap: 5px; flex-wrap: wrap;">${backendsHtml}</div>
        ${rulesHtml}
      </div>
    `;
  }).join('');
}

// -------------------------------------------------------------------------
// Tab 4: Identity Providers & Claims Mapping
// -------------------------------------------------------------------------
function renderSecIdentity() {
  const container = document.getElementById('sec-identity-container');
  if (!container || !secSummary) return;

  const rbacList = secSummary.rbac_interceptors || [];
  if (rbacList.length === 0) {
    container.innerHTML = `<div class="card"><div class="card-body" style="color: var(--text-muted);">No OIDC / JWT identity providers configured.</div></div>`;
    return;
  }

  container.innerHTML = rbacList.map(r => `
    <div class="card">
      <div class="card-header">
        <div class="card-title mono">${esc(r.name)} — Identity Provider</div>
        <span class="pill pill-cyan">${esc(r.provider_type.toUpperCase())}</span>
      </div>
      <div class="card-body" style="display: grid; grid-template-columns: repeat(auto-fit, minmax(240px, 1fr)); gap: 12px; font-size: 12.5px;">
        <div><div style="color: var(--text-muted); font-size: 11px;">JWKS Endpoint</div><div class="mono" style="word-break: break-all;">${esc(r.jwks_url || '— (HMAC / Service Tokens)')}</div></div>
        <div><div style="color: var(--text-muted); font-size: 11px;">Subject Claim Path</div><div class="mono">${esc(r.subject_path)}</div></div>
        <div><div style="color: var(--text-muted); font-size: 11px;">Tenant Claim Path</div><div class="mono">${esc(r.tenant_path || '—')}</div></div>
        <div><div style="color: var(--text-muted); font-size: 11px;">Roles Claim Path</div><div class="mono">${esc(r.roles_path)}</div></div>
        <div><div style="color: var(--text-muted); font-size: 11px;">Permissions Claim Path</div><div class="mono">${esc(r.permissions_path || '—')}</div></div>
      </div>
    </div>
  `).join('');
}

initSecTabs();
refreshSecurityWorkbench();
