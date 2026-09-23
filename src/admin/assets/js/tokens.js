// =========================================================================
// SpectraGQL Admin - Service Tokens & Instant Revocation
// =========================================================================

let cachedTokens = [];

function openTokensModal(tab = 'list') {
  const modal = document.getElementById('tokens-modal');
  if (!modal) return;
  modal.style.display = 'flex';
  switchTokensTab(tab);
  populateTokenAppSelector();
  populateTokenOperationsList();
  loadTokensList();
}

function closeTokensModal() {
  const modal = document.getElementById('tokens-modal');
  if (modal) modal.style.display = 'none';
}

function toggleTokensModal() {
  const modal = document.getElementById('tokens-modal');
  if (!modal) return;
  if (modal.style.display === 'flex') closeTokensModal();
  else openTokensModal();
}

function switchTokensTab(tab) {
  const tabListBtn = document.getElementById('tokens-tab-btn-list');
  const tabCreateBtn = document.getElementById('tokens-tab-btn-create');
  const paneList = document.getElementById('tokens-pane-list');
  const paneCreate = document.getElementById('tokens-pane-create');

  if (tab === 'create') {
    tabListBtn?.classList.remove('active');
    tabCreateBtn?.classList.add('active');
    if (paneList) paneList.style.display = 'none';
    if (paneCreate) paneCreate.style.display = 'flex';
    document.getElementById('create-token-name')?.focus();
  } else {
    tabListBtn?.classList.add('active');
    tabCreateBtn?.classList.remove('active');
    if (paneList) paneList.style.display = 'block';
    if (paneCreate) paneCreate.style.display = 'none';
  }
}

function populateTokenAppSelector() {
  const select = document.getElementById('create-token-app');
  if (!select) return;
  const currentVal = select.value;
  const apps = (knownApps && knownApps.length > 0)
    ? knownApps
    : ((cachedStatus && cachedStatus.apps) ? cachedStatus.apps : []);

  let optionsHtml = '<option value="">🏢 All Applications (*)</option>';
  for (const app of apps) {
    const id = typeof app === 'string' ? app : app.id;
    const name = typeof app === 'object' && app.name ? `${app.name} (${id})` : id;
    optionsHtml += `<option value="${escapeHtml(id)}">${escapeHtml(name)}</option>`;
  }
  select.innerHTML = optionsHtml;
  if (currentVal) select.value = currentVal;
}

function onTokenAppScopeChange(appId) {
  populateTokenOperationsList(appId);
}

async function loadTokensList() {
  try {
    const resp = await fetch('/admin/api/v1/tokens', { headers: getAuthHeaders() });
    if (!resp.ok) return;
    const tokens = await resp.json();
    if (Array.isArray(tokens)) {
      cachedTokens = tokens;
      const activeCount = tokens.filter(t => !t.revoked).length;
      const countEl = document.getElementById('tokens-active-count');
      if (countEl) countEl.innerText = activeCount;
      const badgeEl = document.getElementById('header-tokens-badge');
      if (badgeEl) {
        badgeEl.innerText = activeCount;
        badgeEl.style.display = activeCount > 0 ? 'inline-block' : 'none';
      }
      renderTokensTable(tokens);
    }
  } catch (err) {
    console.error('Failed to load service tokens:', err);
  }
}

function filterTokensList(query) {
  const q = (query || '').toLowerCase().trim();
  if (!q) {
    renderTokensTable(cachedTokens);
    return;
  }
  const filtered = cachedTokens.filter(t =>
    (t.name && t.name.toLowerCase().includes(q)) ||
    (t.id && t.id.toLowerCase().includes(q)) ||
    (t.app_id && t.app_id.toLowerCase().includes(q)) ||
    (t.allowed_operations && t.allowed_operations.some(op => op.toLowerCase().includes(q)))
  );
  renderTokensTable(filtered);
}

function renderTokensTable(tokens) {
  const tbody = document.getElementById('tokens-table-body');
  if (!tbody) return;

  if (!tokens || tokens.length === 0) {
    tbody.innerHTML = `
      <tr>
        <td colspan="7" style="padding: 36px 20px; text-align: center; color: var(--text-muted);">
          <div style="font-size: 24px; margin-bottom: 8px;">🔑</div>
          <div style="font-size: 13px; font-weight: 600; color: var(--text-bright);">No Service Tokens Configured</div>
          <div style="font-size: 12px; margin-top: 4px; color: var(--text-muted); max-width: 420px; margin-left: auto; margin-right: auto;">
            Generate cryptographic tokens to grant external schedulers (Dkron, cron, EventBridge) scoped machine access to execute mutations.
          </div>
          <button class="btn btn-sm" onclick="switchTokensTab('create')" style="margin-top: 14px; background: #00F0FF; color: #000; font-weight: 600; padding: 5px 14px;">+ Generate First Token</button>
        </td>
      </tr>
    `;
    return;
  }

  tbody.innerHTML = tokens.map(t => {
    const isRevoked = t.revoked;
    const statusPill = isRevoked
      ? `<span class="pill" style="background: rgba(239, 68, 68, 0.15); color: #ef4444; border: 1px solid rgba(239, 68, 68, 0.4); font-weight: 600;">REVOKED</span>`
      : `<span class="pill" style="background: rgba(16, 185, 129, 0.15); color: #10b981; border: 1px solid rgba(16, 185, 129, 0.4); font-weight: 600;">ACTIVE</span>`;

    const appScopeBadge = t.app_id
      ? getAppBadge(t.app_id)
      : '<span class="pill" style="background: rgba(56, 189, 248, 0.15); color: #38bdf8; font-weight: 600;">🏢 All (*)</span>';

    const opsBadges = (t.allowed_operations && t.allowed_operations.length > 0)
      ? t.allowed_operations.map(op => {
          const isWild = op === '*';
          return `<span class="pill" style="font-family: ui-monospace, SFMono-Regular, monospace; font-size: 11px; ${isWild ? 'background: rgba(56, 189, 248, 0.2); color: #38bdf8; font-weight: bold;' : ''}">${escapeHtml(op)}</span>`;
        }).join(' ')
      : `<span style="color: var(--text-muted); font-size: 11px;">None</span>`;

    const dateStr = t.created_at ? t.created_at.split('T')[0] : '--';

    const revokeBtn = !isRevoked
      ? `<button class="btn btn-sm" onclick="revokeToken('${escapeHtml(t.id)}', '${escapeHtml(t.name)}')" style="font-size: 11px; padding: 2px 8px; color: #ef4444; border-color: rgba(239,68,68,0.3); background: rgba(239,68,68,0.08);" title="Instantly revoke this token">🚫 Revoke</button>`
      : `<span style="font-size: 11px; color: var(--text-muted); margin-right: 4px;">Revoked</span>`;

    const deleteBtn = `<button class="btn btn-sm" onclick="deleteToken('${escapeHtml(t.id)}', '${escapeHtml(t.name)}')" style="font-size: 11px; padding: 2px 8px; color: #94a3b8; border-color: #334155; background: transparent;" title="Delete token record">🗑️</button>`;

    return `
      <tr style="border-bottom: 1px solid #21262d; ${isRevoked ? 'opacity: 0.65;' : ''}">
        <td style="padding: 12px 14px;">
          <div style="font-weight: 600; color: var(--text-bright);">${escapeHtml(t.name)}</div>
          <div style="font-family: ui-monospace, SFMono-Regular, monospace; font-size: 11px; color: var(--text-muted);">${escapeHtml(t.id)}</div>
        </td>
        <td style="padding: 12px 14px; white-space: nowrap;">
          ${appScopeBadge}
        </td>
        <td style="padding: 12px 14px;">
          <code style="font-size: 12px; font-family: ui-monospace, monospace; color: var(--text-bright);">${escapeHtml(t.masked_secret)}</code>
        </td>
        <td style="padding: 12px 14px;">
          <div style="display: flex; gap: 4px; flex-wrap: wrap; max-width: 320px;">
            ${opsBadges}
          </div>
        </td>
        <td style="padding: 12px 14px;">
          ${statusPill}
        </td>
        <td style="padding: 12px 14px; font-size: 12px; color: var(--text-muted); white-space: nowrap;">
          ${escapeHtml(dateStr)}
        </td>
        <td style="padding: 12px 14px; text-align: right; white-space: nowrap;">
          <div style="display: flex; gap: 6px; justify-content: flex-end; align-items: center;">
            ${revokeBtn}
            ${deleteBtn}
          </div>
        </td>
      </tr>
    `;
  }).join('');
}

function toggleTokenScopeSelector(isScoped) {
  const container = document.getElementById('token-scoped-operations-container');
  if (container) {
    container.style.display = isScoped ? 'block' : 'none';
  }
}

function selectAllTokenOps(checked) {
  const checkboxes = document.querySelectorAll('#token-ops-checkbox-list input[type="checkbox"]');
  checkboxes.forEach(cb => { cb.checked = checked; });
}

function populateTokenOperationsList(appFilter = '') {
  const container = document.getElementById('token-ops-checkbox-list');
  if (!container) return;

  const filterApp = appFilter || document.getElementById('create-token-app')?.value || '';

  let appUpstream = null;
  const apps = (knownApps && knownApps.length > 0)
    ? knownApps
    : ((cachedStatus && cachedStatus.apps) ? cachedStatus.apps : []);
  if (filterApp && apps) {
    const found = apps.find(a => (typeof a === 'string' ? a === filterApp : a.id === filterApp));
    if (found && typeof found === 'object' && found.upstream) {
      appUpstream = found.upstream;
    }
  }

  const ops = new Set();
  if (cachedRoutes && cachedRoutes.routes) {
    for (const r of cachedRoutes.routes) {
      if (!r.operation) continue;
      if (!filterApp) {
        ops.add(r.operation);
      } else {
        const matchesUpstream = appUpstream && r.upstream === appUpstream;
        const matchesName = (r.name && r.name.toLowerCase().includes(filterApp.toLowerCase())) ||
                            (r.operation && r.operation.toLowerCase().includes(filterApp.toLowerCase()));
        if (matchesUpstream || matchesName) {
          ops.add(r.operation);
        }
      }
    }
  }
  if (cachedSchema && cachedSchema.mutations) {
    for (const m of cachedSchema.mutations) {
      if (!m.field_name) continue;
      if (!filterApp) {
        ops.add(m.field_name);
      } else {
        const matchesUpstream = appUpstream && m.target_upstream === appUpstream;
        const matchesName = m.field_name.toLowerCase().includes(filterApp.toLowerCase()) ||
                            (m.route_name && m.route_name.toLowerCase().includes(filterApp.toLowerCase()));
        if (matchesUpstream || matchesName) {
          ops.add(m.field_name);
        }
      }
    }
  }

  if (ops.size === 0 && filterApp) {
    if (cachedSchema && cachedSchema.mutations) {
      for (const m of cachedSchema.mutations) {
        if (m.field_name) ops.add(m.field_name);
      }
    }
    if (cachedRoutes && cachedRoutes.routes) {
      for (const r of cachedRoutes.routes) {
        if (r.operation) ops.add(r.operation);
      }
    }
  }

  if (ops.size === 0) {
    container.innerHTML = '<div style="color: var(--text-muted); font-size: 11.5px; padding: 6px;">No schema operations detected. Refresh schema or enter operations manually.</div>';
    return;
  }

  const sorted = Array.from(ops).sort();
  container.innerHTML = sorted.map(op => `
    <label style="display: flex; align-items: center; gap: 6px; cursor: pointer; padding: 2px 0;">
      <input type="checkbox" value="${escapeHtml(op)}" class="token-op-check">
      <span style="font-family: ui-monospace, SFMono-Regular, monospace;">${escapeHtml(op)}</span>
    </label>
  `).join('');
}

async function handleCreateTokenSubmit(e) {
  e.preventDefault();
  const nameInput = document.getElementById('create-token-name');
  const name = nameInput ? nameInput.value.trim() : '';
  if (!name) {
    showToast('Please enter a friendly token name', 'error');
    return;
  }

  const appSelect = document.getElementById('create-token-app');
  const appVal = appSelect ? appSelect.value.trim() : '';
  const app_id = appVal ? appVal : null;

  const isScoped = document.getElementById('scope-mode-scoped')?.checked ?? false;
  let allowed_operations = ['*'];
  if (isScoped) {
    const checked = Array.from(document.querySelectorAll('#token-ops-checkbox-list input.token-op-check:checked'))
      .map(cb => cb.value);
    if (checked.length === 0) {
      showToast('Select at least one operation for scoped token or choose Full Access (*)', 'error');
      return;
    }
    allowed_operations = checked;
  }

  const submitBtn = document.getElementById('btn-submit-create-token');
  if (submitBtn) {
    submitBtn.disabled = true;
    submitBtn.innerText = 'Generating...';
  }

  try {
    const resp = await adminFetch('/admin/api/v1/tokens', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ name, app_id, allowed_operations })
    });

    if (!resp.ok) {
      const err = await resp.json().catch(() => ({}));
      showToast(`❌ Token creation failed: ${err.message || resp.statusText}`, 'error');
      return;
    }

    const data = await resp.json();
    const banner = document.getElementById('token-created-banner');
    const secretInput = document.getElementById('created-token-secret');
    if (banner && secretInput) {
      secretInput.value = data.secret;
      banner.style.display = 'block';
    }

    nameInput.value = '';
    if (appSelect) appSelect.value = '';
    selectAllTokenOps(false);
    const radioWildcard = document.getElementById('scope-mode-wildcard');
    if (radioWildcard) radioWildcard.checked = true;
    toggleTokenScopeSelector(false);
    populateTokenOperationsList('');

    showToast(`✅ Service token "${name}" generated successfully!`, 'success');
    await loadTokensList();
  } catch (err) {
    showToast(`❌ Network error: ${err.message}`, 'error');
  } finally {
    if (submitBtn) {
      submitBtn.disabled = false;
      submitBtn.innerText = '🔑 Generate Cryptographic Token';
    }
  }
}

function copyCreatedTokenSecret() {
  const input = document.getElementById('created-token-secret');
  if (!input || !input.value) return;
  navigator.clipboard.writeText(input.value).then(() => {
    showToast('📋 Token secret copied to clipboard!', 'success');
  }).catch(() => {
    input.select();
    document.execCommand('copy');
    showToast('📋 Token secret copied to clipboard!', 'success');
  });
}

function dismissCreatedTokenBanner() {
  const banner = document.getElementById('token-created-banner');
  if (banner) banner.style.display = 'none';
  switchTokensTab('list');
}

async function revokeToken(tokenId, tokenName) {
  if (!confirm(`Are you sure you want to instantly revoke service token "${tokenName}"?\n\nExternal schedulers or workers using this secret will be rejected immediately.`)) {
    return;
  }

  try {
    const resp = await adminFetch(`/admin/api/v1/tokens/${encodeURIComponent(tokenId)}/revoke`, {
      method: 'POST'
    });
    if (resp.ok) {
      showToast(`🚫 Token "${tokenName}" instantly revoked`, 'success');
      await loadTokensList();
    } else {
      const err = await resp.json().catch(() => ({}));
      showToast(`❌ Revoke failed: ${err.message || resp.statusText}`, 'error');
    }
  } catch (err) {
    showToast(`❌ Network error: ${err.message}`, 'error');
  }
}

async function deleteToken(tokenId, tokenName) {
  if (!confirm(`Permanently delete record for service token "${tokenName}"?`)) {
    return;
  }

  try {
    const resp = await adminFetch(`/admin/api/v1/tokens/${encodeURIComponent(tokenId)}`, {
      method: 'DELETE'
    });
    if (resp.ok) {
      showToast(`🗑️ Token "${tokenName}" deleted`, 'info');
      await loadTokensList();
    } else {
      const err = await resp.json().catch(() => ({}));
      showToast(`❌ Delete failed: ${err.message || resp.statusText}`, 'error');
    }
  } catch (err) {
    showToast(`❌ Network error: ${err.message}`, 'error');
  }
}
