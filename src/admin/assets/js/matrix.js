// =========================================================================
// SpectraGQL Admin - Route Matrix, Schema Introspection & DNS Rescan
// =========================================================================

function onAppFilterChange(val) {
  selectedAppFilter = val;
  if (typeof loadTraffic === 'function') loadTraffic();
  if (typeof loadEventSink === 'function') loadEventSink();
}

async function loadRoutes() {
  const data = await fetchJSON('/admin/api/v1/routes');
  if (!data) return;
  cachedRoutes = data;
  renderMatrix();
}

async function loadSchema() {
  const data = await fetchJSON('/admin/api/v1/schema');
  if (!data) return;
  cachedSchema = data;

  const asyncCount = data.async_count !== undefined ? data.async_count : (data.mode_b_count || 0);
  const targetedCount = data.targeted_count !== undefined ? data.targeted_count : (data.strangled_count || 0);
  const defaultCount = data.default_fallback_count !== undefined ? data.default_fallback_count : (data.monolith_fallback_count || 0);

  const pct = (data.coverage_percent || 0).toFixed(1);
  const kpiMigrationPct = document.getElementById('kpi-migration-pct');
  if (kpiMigrationPct) kpiMigrationPct.innerText = pct + '%';
  const kpiMigrationMeta = document.getElementById('kpi-migration-meta');
  if (kpiMigrationMeta) kpiMigrationMeta.innerText = `${asyncCount} / ${data.total_mutations} Offloaded (Async)`;

  const total = data.total_mutations || 1;
  const asyncPct = ((asyncCount / total) * 100).toFixed(1);
  const targetedPct = ((targetedCount / total) * 100).toFixed(1);
  const defaultPct = ((defaultCount / total) * 100).toFixed(1);

  if (document.getElementById('seg-async')) document.getElementById('seg-async').style.width = asyncPct + '%';
  if (document.getElementById('seg-targeted')) document.getElementById('seg-targeted').style.width = targetedPct + '%';
  if (document.getElementById('seg-default')) document.getElementById('seg-default').style.width = defaultPct + '%';

  if (document.getElementById('count-async')) document.getElementById('count-async').innerText = asyncCount;
  if (document.getElementById('count-targeted')) document.getElementById('count-targeted').innerText = targetedCount;
  if (document.getElementById('count-default')) document.getElementById('count-default').innerText = defaultCount;

  const driftBox = document.getElementById('drift-container');
  const driftList = document.getElementById('drift-list');
  if (data.drifted_routes && data.drifted_routes.length > 0) {
    if (driftBox) driftBox.style.display = 'block';
    if (driftList) driftList.innerHTML = data.drifted_routes.map(d => `<li>${escapeHtml(d)}</li>`).join('');
  } else {
    if (driftBox) driftBox.style.display = 'none';
  }

  renderMatrix();
}

function toSnakeCase(str) {
  return (str || '').replace(/[A-Z]/g, letter => `_${letter.toLowerCase()}`).replace(/^_/, '');
}

function setMatrixFilter(filter) {
  matrixFilter = filter;
  const buttons = ['all', 'async', 'sync', 'fallback', 'override', 'chassis', 'drift'];
  buttons.forEach(b => {
    const btn = document.getElementById(`btn-matrix-${b}`);
    if (btn) {
      if (b === filter) btn.classList.add('btn-active');
      else btn.classList.remove('btn-active');
    }
  });
  renderMatrix();
}

function onMatrixSearch(query) {
  matrixSearchQuery = (query || '').trim().toLowerCase();
  renderMatrix();
}

function renderMatrix() {
  const tbody = document.getElementById('table-matrix-operations');
  if (!tbody) return;

  const routes = (cachedRoutes && cachedRoutes.routes) ? cachedRoutes.routes : [];
  const mutations = (cachedSchema && cachedSchema.mutations) ? cachedSchema.mutations : [];
  const defaultUpstreamAddr = (cachedRoutes && cachedRoutes.default_upstream_addr) ? cachedRoutes.default_upstream_addr : '127.0.0.1:4000';
  const defaultPolicy = (cachedStatus && (cachedStatus.mode_a_dispatch_policy || cachedStatus.sync_dispatch_policy))
    ? (cachedStatus.mode_a_dispatch_policy || cachedStatus.sync_dispatch_policy)
    : 'response_with_failure';

  const routeByOp = new Map();
  const routeByName = new Map();
  for (const r of routes) {
    if (r.operation) routeByOp.set(r.operation, r);
    if (r.name) routeByName.set(r.name, r);
  }

  const rows = [];
  const processedRouteOps = new Set();

  // 1. Process schema mutations
  for (const m of mutations) {
    const matchedRoute = (m.route_name && routeByName.get(m.route_name)) || routeByOp.get(m.field_name);
    if (matchedRoute) {
      processedRouteOps.add(matchedRoute.operation);
    }

    const opName = m.field_name;
    const routeId = matchedRoute ? matchedRoute.name : (m.route_name || null);
    const isModeB = (matchedRoute && (matchedRoute.mode === 'Async' || matchedRoute.mode === 'B')) || m.classification === 'AsyncReceipt' || m.classification === 'EdgeTerminatedModeB';
    const isTargeted = !isModeB && ((matchedRoute && matchedRoute.upstream && matchedRoute.upstream !== 'default') || m.classification === 'TargetedService' || m.classification === 'Strangled');
    const isConfiguredRoute = !isModeB && !isTargeted && (routeId !== null || m.classification === 'ConfiguredRoute');
    const isFallback = !isModeB && !isTargeted && !isConfiguredRoute;

    const modeLabel = isModeB ? 'Async (Mode B)' : 'Sync (Mode A)';
    const upstreamName = matchedRoute ? matchedRoute.upstream : (m.target_upstream || 'default');
    const upstreamAddr = matchedRoute ? matchedRoute.upstream_addr : (isFallback ? defaultUpstreamAddr : '—');
    const dispatchPolicy = matchedRoute ? matchedRoute.dispatch_policy : (isModeB ? 'event_sink' : (m.dispatch_policy || defaultPolicy));
    const isOverride = matchedRoute ? matchedRoute.is_policy_override : (m.is_policy_override || false);
    const receiptStatus = matchedRoute ? matchedRoute.receipt_status : (m.receipt_status || 'ACCEPTED');
    const enabled = matchedRoute ? matchedRoute.enabled : true;
    const interceptors = matchedRoute ? (matchedRoute.interceptors || []) : [];

    rows.push({
      operation: opName,
      routeId: routeId,
      mode: modeLabel,
      isModeB: isModeB,
      isTargeted: isTargeted,
      isConfiguredRoute: isConfiguredRoute,
      isFallback: isFallback,
      upstream: upstreamName,
      upstreamAddr: upstreamAddr,
      dispatchPolicy: dispatchPolicy,
      isOverride: isOverride,
      receiptStatus: receiptStatus,
      enabled: enabled,
      interceptors: interceptors,
      inSchema: true,
      isDrifted: false,
    });
  }

  // 2. Process configured routes not in schema (chassis, drifted or uninspected)
  for (const r of routes) {
    if (!processedRouteOps.has(r.operation)) {
      const isModeB = r.mode === 'Async' || r.mode === 'B';
      const isChassis = (r.interceptors && r.interceptors.includes('deploy_guard')) ||
        ['deployFluxcell', 'activateFluxcell', 'removeFluxcell'].includes(r.operation);
      const isDrifted = !isChassis && (r.enabled !== false) && cachedSchema && (cachedSchema.total_mutations > 0 || (cachedSchema.drifted_routes && cachedSchema.drifted_routes.length > 0));
      rows.push({
        operation: r.operation,
        routeId: r.name,
        mode: isModeB ? 'Async (Mode B)' : 'Sync (Mode A)',
        isModeB: isModeB,
        isChassis: isChassis,
        isTargeted: !isModeB && !isChassis && r.upstream && r.upstream !== 'default',
        isConfiguredRoute: !isModeB && !isChassis && (!r.upstream || r.upstream === 'default'),
        isFallback: false,
        upstream: isChassis ? 'edge (spectra-flux)' : r.upstream,
        upstreamAddr: isChassis ? 'chassis internal' : r.upstream_addr,
        dispatchPolicy: r.dispatch_policy,
        isOverride: r.is_policy_override,
        receiptStatus: r.receipt_status,
        enabled: r.enabled,
        interceptors: r.interceptors || [],
        inSchema: false,
        isDrifted: isDrifted,
      });
    }
  }

  // If no data loaded yet
  if (rows.length === 0) {
    tbody.innerHTML = '<tr><td colspan="7" style="text-align: center; color: var(--text-muted); padding: 24px;">Awaiting schema introspection and route configuration...</td></tr>';
    const countEl = document.getElementById('matrix-match-count');
    if (countEl) countEl.innerText = '0 operations';
    return;
  }

  // Filter rows
  let filtered = rows;
  if (matrixFilter === 'async') {
    filtered = filtered.filter(r => r.isModeB);
  } else if (matrixFilter === 'sync') {
    filtered = filtered.filter(r => r.isTargeted || r.isConfiguredRoute);
  } else if (matrixFilter === 'fallback') {
    filtered = filtered.filter(r => r.isFallback);
  } else if (matrixFilter === 'override') {
    filtered = filtered.filter(r => r.isOverride);
  } else if (matrixFilter === 'chassis') {
    filtered = filtered.filter(r => r.isChassis);
  } else if (matrixFilter === 'drift') {
    filtered = filtered.filter(r => r.isDrifted);
  }

  if (matrixSearchQuery) {
    filtered = filtered.filter(r => {
      const op = (r.operation || '').toLowerCase();
      const route = (r.routeId || '').toLowerCase();
      const up = (r.upstream || '').toLowerCase();
      const addr = (r.upstreamAddr || '').toLowerCase();
      const policy = (r.dispatchPolicy || '').toLowerCase();
      return op.includes(matrixSearchQuery) ||
             route.includes(matrixSearchQuery) ||
             up.includes(matrixSearchQuery) ||
             addr.includes(matrixSearchQuery) ||
             policy.includes(matrixSearchQuery);
    });
  }

  const countEl = document.getElementById('matrix-match-count');
  if (countEl) {
    countEl.innerText = `Showing ${filtered.length} of ${rows.length} operations`;
  }

  if (filtered.length === 0) {
    tbody.innerHTML = `<tr><td colspan="7" style="text-align: center; color: var(--text-muted); padding: 24px;">No operations matching filter "${escapeHtml(matrixSearchQuery || matrixFilter)}".</td></tr>`;
    return;
  }

  tbody.innerHTML = filtered.map(r => {
    let aliasBadge = '';
    if (r.routeId && r.routeId !== r.operation && r.routeId !== toSnakeCase(r.operation)) {
      aliasBadge = `<div style="font-size: 11px; color: var(--text-muted); margin-top: 2px;">Alias: <code>${escapeHtml(r.routeId)}</code></div>`;
    }

    let routeSubtitle = '';
    if (r.routeId) {
      routeSubtitle = `<div style="font-size: 11px; color: var(--text-muted); margin-top: 2px;">Route: <code>${escapeHtml(r.routeId)}</code></div>`;
    } else {
      routeSubtitle = `<div style="font-size: 11px; color: var(--text-muted); margin-top: 2px; font-style: italic;">service fallback</div>`;
    }

    const modePill = r.isModeB
      ? '<span class="pill pill-mode-b">🚀 Async (Mode B)</span>'
      : '<span class="pill pill-strangled">🔀 Sync (Mode A)</span>';

    let targetHtml = '';
    if (r.isChassis) {
      targetHtml = `<div><span class="pill pill-mode-b">Edge Chassis</span></div><div style="font-size: 11px; color: var(--text-muted); margin-top: 2px;">spectra-flux worker</div>`;
    } else if (r.isModeB) {
      targetHtml = `<div><span class="pill pill-mode-b">Event Sink</span></div><div style="font-size: 11px; color: var(--text-muted); margin-top: 2px;">Receipt: <code>${escapeHtml(r.receiptStatus || 'ACCEPTED')}</code></div>`;
    } else if (r.upstream && r.upstream !== 'default') {
      targetHtml = `<div><span class="pill pill-upstream">${escapeHtml(r.upstream)}</span></div><div style="font-size: 11px; color: var(--text-muted); margin-top: 2px;"><code>${escapeHtml(r.upstreamAddr)}</code></div>`;
    } else {
      targetHtml = `<div><span class="pill pill-service">default</span></div><div style="font-size: 11px; color: var(--text-muted); margin-top: 2px;"><code>${escapeHtml(r.upstreamAddr)}</code></div>`;
    }

    let policyPill = '';
    if (r.isChassis) {
      policyPill = '<span class="pill pill-mode-b" style="font-size: 11px;">deploy_guard</span>';
    } else if (r.isModeB) {
      policyPill = '<span class="pill pill-service" style="font-size: 11px;">— (Async Receipt)</span>';
    } else {
      const pol = r.dispatchPolicy || 'response_with_failure';
      let polColorClass = 'pill-success';
      if (pol === 'none') polColorClass = 'pill-service';
      else if (pol === 'raw_audit') polColorClass = 'pill-replay';
      else if (pol === 'response_only') polColorClass = 'pill-mode-b';

      const tagHtml = r.isOverride
        ? '<span class="pill pill-policy-override" style="font-size: 10px; margin-left: 4px;" title="Route-level explicit override">override</span>'
        : '<span class="pill pill-policy-inherited" style="font-size: 10px; margin-left: 4px;" title="Inherited from global [gql.sync]">inherited</span>';

      policyPill = `<span class="pill ${polColorClass}" style="font-size: 11.5px;">${escapeHtml(pol)}</span>${tagHtml}`;
    }

    let statusPill = '';
    if (r.enabled === false) {
      statusPill = r.isChassis
        ? '<span class="pill pill-service">⏸ Chassis (Disabled)</span>'
        : '<span class="pill pill-danger">⏸ Disabled</span>';
    } else if (r.isChassis) {
      statusPill = '<span class="pill pill-mode-b">🛠️ Chassis Management</span>';
    } else if (r.isDrifted) {
      statusPill = '<span class="pill pill-warning">⚠️ Schema Drift</span>';
    } else if (r.isModeB) {
      statusPill = '<span class="pill pill-success">✓ Edge Terminated</span>';
    } else if (r.isTargeted) {
      statusPill = '<span class="pill pill-success">✓ Strangled</span>';
    } else if (r.isConfiguredRoute) {
      statusPill = '<span class="pill pill-primary">🔀 Configured Route</span>';
    } else {
      statusPill = '<span class="pill pill-service">🌐 Service Fallback</span>';
    }

    let interceptorsHtml = '<span style="color: var(--text-muted);">—</span>';
    if (r.interceptors && r.interceptors.length > 0) {
      interceptorsHtml = r.interceptors.map(i => `<span class="pill pill-warning" style="font-size: 11px; margin-right: 4px;">🛡️ ${escapeHtml(i)}</span>`).join('');
    }

    return `
      <tr>
        <td style="white-space: nowrap;">
          <div style="font-weight: 700; color: var(--text-bright); font-size: 13.5px; white-space: nowrap;">${escapeHtml(r.operation)}</div>
          ${routeSubtitle}
          ${aliasBadge}
        </td>
        <td style="white-space: nowrap;">${modePill}</td>
        <td style="white-space: nowrap;">${targetHtml}</td>
        <td style="white-space: nowrap;">${policyPill}</td>
        <td style="white-space: nowrap;">${statusPill}</td>
        <td style="white-space: nowrap;">${interceptorsHtml}</td>
        <td style="white-space: nowrap; text-align: right;">
            <a href="/admin/asyncapi#channel-${escapeHtml(r.operation.toLowerCase())}" target="_blank" rel="noopener noreferrer" class="btn btn-sm" style="font-size: 11px; padding: 4px 8px; display: inline-flex; align-items: center; gap: 4px; border-color: rgba(56, 189, 248, 0.4); background: rgba(56, 189, 248, 0.08); color: #38bdf8; white-space: nowrap; margin-right: 4px; text-decoration: none;" title="View AsyncAPI 3.0 event contract and schemas for ${escapeHtml(r.operation)} in a new tab">
              <span>📑</span> AsyncAPI ↗
            </a>
          ` : ''}
          <button class="btn btn-sm" onclick="openScheduleModal('${escapeHtml(r.operation)}', '${r.isModeB ? 'Async' : 'Sync'}')" style="font-size: 11px; padding: 4px 10px; display: inline-flex; align-items: center; gap: 4px; border-color: rgba(168, 85, 247, 0.4); background: rgba(168, 85, 247, 0.08); color: #c084fc; white-space: nowrap;" title="Build, run or schedule this mutation">
            <span>⏱️</span> Schedule
          </button>
        </td>
      </tr>
    `;
  }).join('');
}

async function loadIdemp() {
  const idemp = await fetchJSON('/admin/api/v1/idempotency');
  if (idemp) {
    const backendEl = document.getElementById('kpi-idemp-backend');
    if (backendEl) backendEl.innerText = idemp.backend.toUpperCase();
    const metaEl = document.getElementById('kpi-idemp-meta');
    if (metaEl) metaEl.innerText = `TTL: ${idemp.ttl_secs}s • Cap: ${idemp.max_capacity} • Active: ${idemp.active_records}`;
  }
}

async function refreshSchema() {
  const btn1 = document.getElementById('btn-refresh-schema');
  const btn2 = document.getElementById('btn-refresh-schema-matrix');
  if (btn1) { btn1.innerText = 'Refreshing...'; btn1.disabled = true; }
  if (btn2) { btn2.innerText = 'Refreshing...'; btn2.disabled = true; }
  try {
    await fetch('/admin/api/v1/schema/refresh', { method: 'POST' });
    await Promise.all([loadSchema(), loadRoutes()]);
  } finally {
    if (btn1) { btn1.innerText = 'Refresh Schema'; btn1.disabled = false; }
    if (btn2) { btn2.innerText = '🔄 Refresh Schema'; btn2.disabled = false; }
  }
}

async function rescanDns() {
  const btn = document.getElementById('btn-rescan-dns');
  if (btn) {
    btn.innerText = '⏳ Scanning...';
    btn.disabled = true;
  }
  try {
    const resp = await adminFetch('/admin/api/v1/dns/rescan', { method: 'POST' });
    const data = await resp.json();
    if (resp.ok) {
      const changed = data.changed_count || 0;
      const total = data.total_upstreams || 0;
      const duration = (data.duration_ms || 0).toFixed(1);
      if (btn) {
        btn.innerText = changed > 0 ? `✅ Updated (${changed}/${total})` : `✅ Up to date (${total})`;
        btn.style.borderColor = 'var(--success)';
        btn.style.color = '#3fb950';
      }
      showToast(
        changed > 0
          ? `🌐 DNS Rescanned: ${changed} of ${total} upstreams updated (${duration}ms)`
          : `🌐 DNS Rescanned: all ${total} upstreams up to date (${duration}ms)`,
        changed > 0 ? 'success' : 'info'
      );
      await Promise.all([loadRoutes(), typeof loadStatus === 'function' ? loadStatus() : Promise.resolve()]);
    } else {
      if (btn) {
        btn.innerText = '❌ Failed';
        btn.style.borderColor = 'var(--danger)';
        btn.style.color = '#f85149';
      }
      showToast(`DNS Rescan failed: ${data.message || data.error}`, 'error');
    }
  } catch (err) {
    if (btn) {
      btn.innerText = '❌ Error';
      btn.style.borderColor = 'var(--danger)';
      btn.style.color = '#f85149';
    }
    showToast(`DNS Rescan network error: ${err.message}`, 'error');
  } finally {
    setTimeout(() => {
      if (btn) {
        btn.innerText = '🌐 Rescan DNS';
        btn.disabled = false;
        btn.style.borderColor = '';
        btn.style.color = '';
      }
    }, 3000);
  }
}
