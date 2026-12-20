// =========================================================================
// SpectraGQL Admin - Live Traffic, Event Sink & Worker Telemetry
// =========================================================================

async function loadStatus() {
  const status = await fetchJSON('/admin/api/v1/status');
  if (status) {
    cachedStatus = status;
    updateAuthUIState();
    const uptimeEl = document.getElementById('uptime-display');
    if (uptimeEl) uptimeEl.innerText = 'Uptime: ' + formatUptime(status.uptime_seconds);
    const brokerMethodEl = document.getElementById('kpi-broker-method');
    if (brokerMethodEl) brokerMethodEl.innerText = status.broker_method;
    const brokerAddrEl = document.getElementById('kpi-broker-addr');
    if (brokerAddrEl) brokerAddrEl.innerText = 'Target: ' + status.broker_addr;
    const gwStatusEl = document.getElementById('gateway-status');
    if (gwStatusEl) gwStatusEl.innerText = status.broker_status.toUpperCase();

    setGatewayReachability(true);
    const defaultPolicy = status.mode_a_dispatch_policy || status.sync_dispatch_policy || 'response_with_failure';
    const policyEl = document.getElementById('kpi-dispatch-policy');
    if (policyEl) {
      policyEl.innerText = defaultPolicy;
    }

    if (typeof renderMatrix === 'function') renderMatrix();

    if (status.apps && Array.isArray(status.apps)) {
      const appSelect = document.getElementById('app-select');
      if (appSelect) {
        const currentVal = appSelect.value;
        const appsJson = JSON.stringify(status.apps);
        if (appsJson !== JSON.stringify(knownApps)) {
          knownApps = status.apps;
          let optionsHtml = '<option value="all">🏢 All Applications</option>';
          for (const app of status.apps) {
            const label = app.name ? `${app.name} (${app.id})` : app.id;
            optionsHtml += `<option value="${escapeHtml(app.id)}">${escapeHtml(label)}</option>`;
          }
          appSelect.innerHTML = optionsHtml;
          if (status.apps.some(a => a.id === currentVal) || currentVal === 'all') {
            appSelect.value = currentVal;
          }
        }
      }
    }
  } else {
    setGatewayReachability(false);
  }
}


async function loadEventSink() {
  const data = await fetchJSON('/admin/api/v1/eventsink');
  if (!data) return;

  if (data.brokerType) {
    const secTitle = document.getElementById('eventsink-section-title');
    if (secTitle) secTitle.innerText = `${data.brokerType} Event Sink & Consumer Observability`;
  }
  const capEl = document.getElementById('eventsink-capabilities');
  if (capEl) {
    if (data.capabilities && data.capabilities.length > 0) {
      capEl.innerHTML = data.capabilities.map(c => `<span class="pill pill-mode-b" style="font-size: 11px;">${c}</span>`).join('');
    } else {
      capEl.innerHTML = '';
    }
  }

  const statusBadge = document.getElementById('eventsink-status-badge');
  if (statusBadge) {
    if (data.status === 'online') {
      statusBadge.className = 'pill pill-success';
      statusBadge.innerText = 'Online';
    } else {
      statusBadge.className = 'pill pill-warning';
      statusBadge.innerText = data.status.toUpperCase();
    }
  }

  if (data.stream) {
    const s = data.stream;
    const strName = document.getElementById('stream-name');
    if (strName) strName.innerText = s.name;
    const strStorage = document.getElementById('stream-storage');
    if (strStorage) strStorage.innerText = `Storage: ${s.storage}`;
    const strMsgs = document.getElementById('stream-messages');
    if (strMsgs) strMsgs.innerText = s.messages;
    const strBytes = document.getElementById('stream-bytes');
    if (strBytes) strBytes.innerText = `Size: ${s.bytesFormatted}`;
    const strSeq = document.getElementById('stream-seq');
    if (strSeq) strSeq.innerText = `Seq: ${s.firstSeq} → ${s.lastSeq}`;
    const strSubj = document.getElementById('stream-subjects');
    if (strSubj) strSubj.innerText = `Subjects: ${s.subjects.join(', ')}`;
    const strConsumerCount = document.getElementById('stream-consumer-count');
    if (strConsumerCount) strConsumerCount.innerText = s.consumerCount;

    const kpiMsgs = document.getElementById('kpi-stream-msgs');
    if (kpiMsgs) kpiMsgs.innerText = `${s.messages} msgs`;
  }

  const tbody = document.getElementById('table-consumers');
  if (!tbody) return;

  if (!data.consumers || data.consumers.length === 0) {
    tbody.innerHTML = '<tr><td colspan="9" style="text-align: center; color: var(--text-muted);">No durable consumers bound to this stream.</td></tr>';
    const lagKpi = document.getElementById('kpi-stream-lag');
    if (lagKpi) lagKpi.innerText = '0 active consumers';
    return;
  }

  const registeredWorkers = (await fetchJSON('/admin/api/v1/workers')) || [];
  const workerAppMap = {};
  for (const w of registeredWorkers) {
    if (w.workerId && w.appId) {
      workerAppMap[w.workerId] = w.appId;
    }
  }

  let consumers = data.consumers;
  if (selectedAppFilter !== 'all') {
    consumers = consumers.filter(c => {
      const registeredApp = workerAppMap[c.name];
      if (registeredApp) return registeredApp === selectedAppFilter;
      if (c.filterSubject && (c.filterSubject.includes(`.${selectedAppFilter}.`) || c.filterSubject.endsWith(`.${selectedAppFilter}`))) return true;
      if (c.name.toLowerCase().includes(selectedAppFilter.toLowerCase())) return true;
      return c.filterSubject === 'mutation.*' || c.filterSubject === 'mutation.>' || c.filterSubject === '*';
    });
  }

  if (consumers.length === 0) {
    tbody.innerHTML = `<tr><td colspan="9" style="text-align: center; color: var(--text-muted);">No durable consumers found matching application '${escapeHtml(selectedAppFilter)}'.</td></tr>`;
    return;
  }

  let totalLag = 0;
  let totalUnacked = 0;
  tbody.innerHTML = consumers.map(c => {
    totalLag += c.numPending;
    totalUnacked += c.numAckPending;

    let detectedApp = workerAppMap[c.name];
    if (!detectedApp && c.filterSubject) {
      const parts = c.filterSubject.split('.');
      if (parts.length >= 2 && parts[0] === 'mutation' && parts[1] !== '*' && parts[1] !== '>') {
        detectedApp = parts[1];
      }
    }

    const lagPill = c.numPending === 0
      ? '<span class="pill pill-success">0 lag (Up to date)</span>'
      : `<span class="pill pill-warning">${c.numPending} pending</span>`;

    const unackedPill = c.numAckPending === 0
      ? '<span class="pill pill-success">0 unacked</span>'
      : `<span class="pill pill-danger">${c.numAckPending} unacked</span>`;

    const connPill = c.pushBound
      ? '<span class="pill pill-success">● Connected (Push)</span>'
      : '<span class="pill pill-monolith">Pull / Idle</span>';

    return `
      <tr>
        <td><strong><code>${c.name}</code></strong></td>
        <td>${getAppBadge(detectedApp)}</td>
        <td><code>${c.filterSubject || '*'}</code></td>
        <td>${lagPill}</td>
        <td>${unackedPill}</td>
        <td><code>${c.numRedelivered}</code></td>
        <td><code>${c.lastDeliveredSeq} / ${c.ackFloorSeq}</code></td>
        <td>${connPill}</td>
        <td>
          <button class="btn btn-sm" onclick="openWorkerLogsModal('${escapeHtml(c.name)}')" style="padding: 3px 9px; font-size: 11px; background: #0284c7; color: white; border: none; border-radius: 4px; cursor: pointer; display: inline-flex; align-items: center; gap: 4px;">
            📄 Logs
          </button>
        </td>
      </tr>
    `;
  }).join('');

  const lagSummary = document.getElementById('stream-lag-summary');
  if (lagSummary) lagSummary.innerText = `Total Unacked: ${totalUnacked}`;
  const kpiLag = document.getElementById('kpi-stream-lag');
  if (kpiLag) kpiLag.innerText = totalLag === 0 ? '0 lag (Up to date)' : `${totalLag} msgs lag`;
}

async function loadTraffic() {
  const url = selectedAppFilter !== 'all'
    ? `/admin/api/v1/traffic?app=${encodeURIComponent(selectedAppFilter)}`
    : '/admin/api/v1/traffic';
  const data = await fetchJSON(url);
  if (!data) return;

  rawTrafficRecords = data.records || [];
  const stats = data.stats;
  if (stats) {
    const kpiTotal = document.getElementById('kpi-traffic-total');
    if (kpiTotal) kpiTotal.innerText = `${stats.totalRequests} reqs`;
    const kpiLatency = document.getElementById('kpi-traffic-latency');
    if (kpiLatency) kpiLatency.innerText = `Avg Latency: ${stats.avgLatencyMs.toFixed(2)}ms`;

    const asyncCount = stats.asyncRequests !== undefined ? stats.asyncRequests : stats.modeBRequests;
    const syncCount = stats.syncRequests !== undefined ? stats.syncRequests : stats.modeARequests;

    const statTotal = document.getElementById('traffic-stat-total');
    if (statTotal) statTotal.innerText = stats.totalRequests;
    if (document.getElementById('traffic-stat-async')) document.getElementById('traffic-stat-async').innerText = asyncCount;
    if (document.getElementById('traffic-stat-sync')) document.getElementById('traffic-stat-sync').innerText = syncCount;
    if (document.getElementById('traffic-stat-mode-b')) document.getElementById('traffic-stat-mode-b').innerText = asyncCount;
    if (document.getElementById('traffic-stat-mode-a')) document.getElementById('traffic-stat-mode-a').innerText = syncCount;
    const statErrors = document.getElementById('traffic-stat-errors');
    if (statErrors) statErrors.innerText = stats.errorRequests;
    const statLatency = document.getElementById('traffic-stat-latency');
    if (statLatency) statLatency.innerText = `${stats.avgLatencyMs.toFixed(2)}ms`;
  }

  renderTrafficTable();
}

function renderTrafficTable() {
  const tbody = document.getElementById('table-traffic');
  if (!tbody) return;
  let filtered = rawTrafficRecords;

  if (selectedAppFilter !== 'all') {
    filtered = filtered.filter(r => (r.appId || r.app_id || 'default') === selectedAppFilter);
  }

  if (currentFilter === 'mutations') {
    filtered = filtered.filter(r => r.operationType === 'Mutation');
  } else if (currentFilter === 'queries') {
    filtered = filtered.filter(r => r.operationType === 'Query');
  } else if (currentFilter === 'async' || currentFilter === 'mode-b') {
    filtered = filtered.filter(r => r.mode.includes('Async') || r.mode.includes('Mode B'));
  } else if (currentFilter === 'sync' || currentFilter === 'mode-a') {
    filtered = filtered.filter(r => r.mode.includes('Sync') || r.mode.includes('Mode A') || r.mode.includes('REST'));
  } else if (currentFilter === 'rest') {
    filtered = filtered.filter(r => r.operationType === 'REST' || r.mode.includes('REST'));
  } else if (currentFilter === 'errors') {
    filtered = filtered.filter(r => r.statusCode >= 400 || (r.receiptStatus && r.receiptStatus.includes('FAIL')));
  } else if (currentFilter === 'audited') {
    filtered = filtered.filter(r => r.auditTag || r.audit_tag);
  }

  if (filtered.length === 0) {
    tbody.innerHTML = '<tr><td colspan="9" style="text-align: center; color: var(--text-muted);">No matching transactions recorded.</td></tr>';
    return;
  }

  let html = '';
  for (const r of filtered) {
    let modePillClass = 'pill-mode-b';
    if (r.mode.includes('Sync') || r.mode.includes('Mode A') || r.mode.includes('REST')) modePillClass = 'pill-query';
    else if (r.mode.includes('Replay')) modePillClass = 'pill-replay';
    else if (r.mode.includes('Reject')) modePillClass = 'pill-danger';

    const statusPill = r.statusCode < 300
      ? `<span class="pill pill-success">${r.statusCode} OK</span>`
      : r.statusCode < 400
        ? `<span class="pill pill-monolith">${r.statusCode}</span>`
        : `<span class="pill pill-danger">${r.statusCode}</span>`;

    const isExpanded = expandedRowId === r.id;
    const appVal = r.appId || r.app_id || 'default';
    const auditTag = r.auditTag || r.audit_tag;
    const auditRule = r.auditRule || r.audit_rule;
    const auditBadge = auditTag
      ? `<span class="pill pill-warning" style="margin-left: 6px; font-size: 11px;" title="CEL Audit Rule: ${escapeHtml(auditRule || '')}">🏷️ ${escapeHtml(auditTag)}</span>`
      : '';
    const opNameHtml = r.operationName ? escapeHtml(r.operationName) : '<em>anonymous</em>';
    const isRestRecord = r.operationType === 'REST' || r.mode.includes('REST');

    html += `
      <tr class="traffic-row" onclick="toggleRowDetails('${r.id}')">
        <td><code style="color: var(--text-muted);">${r.timestampFormatted}</code></td>
        <td>${getAppBadge(appVal)}</td>
        <td><strong>${escapeHtml(r.method)}</strong></td>
        <td><strong>${opNameHtml}</strong>${auditBadge}</td>
        <td><span class="pill pill-monolith">${escapeHtml(r.operationType)}</span></td>
        <td><span class="pill ${modePillClass}">${escapeHtml(r.mode)}</span></td>
        <td><code style="font-size: 11px;">${escapeHtml(r.target)}</code></td>
        <td>${statusPill}</td>
        <td><code>${r.latencyMs.toFixed(2)}ms</code></td>
      </tr>
    `;

    let formattedVars = r.variablesPreview;
    if (r.variablesPreview) {
      try {
        formattedVars = JSON.stringify(JSON.parse(r.variablesPreview), null, 2);
      } catch (_) {}
    }

    let formattedError = r.errorPreview;
    if (r.errorPreview) {
      try {
        formattedError = JSON.stringify(JSON.parse(r.errorPreview), null, 2);
      } catch (_) {}
    }

    let formattedResponse = r.responsePreview;
    if (r.responsePreview) {
      try {
        formattedResponse = JSON.stringify(JSON.parse(r.responsePreview), null, 2);
      } catch (_) {}
    }

    if (isExpanded) {
      html += `
        <tr class="drawer-row">
          <td colspan="9">
            <div style="display: grid; grid-template-columns: repeat(auto-fit, minmax(200px, 1fr)); gap: 12px; margin-bottom: 12px;">
              <div><span class="meta-key">Application:</span><br><span class="meta-val">${escapeHtml(appVal)}</span></div>
              <div><span class="meta-key">Command ID (UUIDv7):</span><br><span class="meta-val">${r.id}</span></div>
              <div><span class="meta-key">HLC Timestamp:</span><br><span class="meta-val">${r.hlc}</span></div>
              <div><span class="meta-key">Client IP:</span><br><span class="meta-val">${r.clientIp}</span></div>
              <div><span class="meta-key">Receipt Status:</span><br><span class="meta-val">${r.receiptStatus || 'N/A'}</span></div>
              ${auditTag ? `<div><span class="meta-key">CEL Audit Flag:</span><br><span class="pill pill-warning">🏷️ ${escapeHtml(auditTag)}</span> ${auditRule ? `<span style="font-size: 11px; color: var(--text-muted);">(${escapeHtml(auditRule)})</span>` : ''}</div>` : ''}
            </div>
            ${r.queryPreview ? `
              <div style="margin-top: 8px;">
                <div style="display: flex; justify-content: space-between; align-items: center; margin-bottom: 4px;">
                  <span class="meta-key">${isRestRecord ? 'Request URI:' : 'GraphQL Query:'}</span>
                  <button class="btn btn-sm" onclick="copyDrawerCode(this)" title="${isRestRecord ? 'Copy Request URI' : 'Copy GraphQL Query'}">Copy</button>
                </div>
                <div class="code-box" style="white-space: pre-wrap; font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-size: 11.5px; line-height: 1.5; color: #cbd5e1; background: #0b1329; border: 1px solid #1e293b; padding: 10px; border-radius: 6px;">${escapeHtml(r.queryPreview)}</div>
              </div>
            ` : ''}
            ${r.variablesPreview ? `
              <div style="margin-top: 8px;">
                <div style="display: flex; justify-content: space-between; align-items: center; margin-bottom: 4px;">
                  <span class="meta-key">GraphQL Variables:</span>
                  <button class="btn btn-sm" onclick="copyDrawerCode(this)" title="Copy Variables JSON">Copy</button>
                </div>
                <div class="code-box" style="white-space: pre-wrap; font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-size: 11.5px; line-height: 1.5; color: #cbd5e1; background: #0b1329; border: 1px solid #1e293b; padding: 10px; border-radius: 6px;">${escapeHtml(formattedVars)}</div>
              </div>
            ` : ''}
            ${r.errorPreview ? `
              <div style="margin-top: 8px;">
                <div style="display: flex; justify-content: space-between; align-items: center; margin-bottom: 4px;">
                  <span class="meta-key" style="color: var(--danger); font-weight: 600;">Upstream Error Response Preview (Bounded 4KB):</span>
                  <button class="btn btn-sm" onclick="copyDrawerCode(this)" title="Copy Error JSON">Copy</button>
                </div>
                <div class="code-box" style="white-space: pre-wrap; font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-size: 11.5px; line-height: 1.5; color: #f87171; background: #1c1012; border: 1px solid rgba(248, 81, 73, 0.4); padding: 10px; border-radius: 6px;">${escapeHtml(formattedError)}</div>
              </div>
            ` : ''}
            ${r.responsePreview && !r.errorPreview ? `
              <div style="margin-top: 8px;">
                <div style="display: flex; justify-content: space-between; align-items: center; margin-bottom: 4px;">
                  <span class="meta-key" style="color: var(--accent-cyan); font-weight: 600;">Audited Response Body Preview (Bounded 4KB):</span>
                  <button class="btn btn-sm" onclick="copyDrawerCode(this)" title="Copy Response JSON">Copy</button>
                </div>
                <div class="code-box" style="white-space: pre-wrap; font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-size: 11.5px; line-height: 1.5; color: #7ee787; background: #050911; border: 1px solid var(--border); padding: 10px; border-radius: 6px;">${escapeHtml(formattedResponse)}</div>
              </div>
            ` : ''}
          </td>
        </tr>
      `;
    }
  }

  tbody.innerHTML = html;
}

function toggleRowDetails(id) {
  if (expandedRowId === id) {
    expandedRowId = null;
  } else {
    expandedRowId = id;
  }
  renderTrafficTable();
}

function setTrafficFilter(filter) {
  currentFilter = filter;
  const btns = {
    'all': 'btn-filter-all',
    'mutations': 'btn-filter-mutations',
    'queries': 'btn-filter-queries',
    'async': 'btn-filter-async',
    'sync': 'btn-filter-sync',
    'mode-b': 'btn-filter-mode-b',
    'errors': 'btn-filter-errors',
    'audited': 'btn-filter-audited',
  };
  for (const [k, id] of Object.entries(btns)) {
    const el = document.getElementById(id);
    if (el) {
      if (k === filter) el.classList.add('btn-active');
      else el.classList.remove('btn-active');
    }
  }
  renderTrafficTable();
}

async function clearTraffic() {
  await fetch('/admin/api/v1/traffic/clear', { method: 'POST' });
  rawTrafficRecords = [];
  expandedRowId = null;
  loadTraffic();
}

function toggleAutoRefresh() {
  autoRefreshActive = !autoRefreshActive;
  const btn = document.getElementById('btn-toggle-auto');
  if (btn) {
    if (autoRefreshActive) {
      btn.innerText = '● Live (2s)';
      btn.className = 'btn btn-primary';
    } else {
      btn.innerText = '○ Paused';
      btn.className = 'btn';
    }
  }
}

function copyDrawerCode(btn) {
  const codeBox = btn.closest('div').nextElementSibling;
  if (!codeBox) return;
  const text = codeBox.innerText;
  navigator.clipboard.writeText(text).then(() => {
    const orig = btn.innerText;
    btn.innerText = 'Copied!';
    btn.style.borderColor = 'var(--primary)';
    btn.style.color = 'var(--primary)';
    setTimeout(() => {
      btn.innerText = orig;
      btn.style.borderColor = '';
      btn.style.color = '';
    }, 1500);
  }).catch(err => {
    console.error('Clipboard copy failed:', err);
  });
}

let currentWorkerId = null;

async function openWorkerLogsModal(workerId) {
  currentWorkerId = workerId;
  const titleEl = document.getElementById('modal-worker-title');
  if (titleEl) titleEl.innerText = `Worker: ${workerId}`;
  const subEl = document.getElementById('modal-worker-subtitle');
  if (subEl) subEl.innerText = `Universal Consumer Telemetry (Direct API & Broker SWTP) for '${workerId}'`;
  const m = document.getElementById('worker-logs-modal');
  if (m) m.style.display = 'flex';
  await refreshWorkerLogs();
}

function closeWorkerLogsModal() {
  const m = document.getElementById('worker-logs-modal');
  if (m) m.style.display = 'none';
  currentWorkerId = null;
}

async function refreshWorkerLogs() {
  if (!currentWorkerId) return;
  const btn = document.getElementById('btn-refresh-worker-logs');
  if (btn) {
    btn.innerText = 'Fetching...';
    btn.disabled = true;
  }

  const bodyEl = document.getElementById('modal-worker-body');
  const statusEl = document.getElementById('modal-worker-status');

  try {
    const resp = await fetch(`/admin/api/v1/workers/${encodeURIComponent(currentWorkerId)}/logs`);
    const data = await resp.json();

    if (!resp.ok || data.status === 'unavailable' || data.error) {
      if (statusEl) {
        statusEl.className = 'pill pill-danger';
        statusEl.innerText = 'OFFLINE / UNRESPONSIVE';
      }
      const uptimeEl = document.getElementById('worker-meta-uptime');
      if (uptimeEl) uptimeEl.innerText = '--';
      const procEl = document.getElementById('worker-meta-processed');
      if (procEl) procEl.innerText = '--';
      const errEl = document.getElementById('worker-meta-errors');
      if (errEl) errEl.innerText = '--';
      const hlcEl = document.getElementById('worker-meta-hlc');
      if (hlcEl) hlcEl.innerText = '--';

      if (bodyEl) {
        bodyEl.innerHTML = `
          <div style="padding: 24px; text-align: center; color: #f87171; background: #2a1215; border: 1px solid #7f1d1d; border-radius: 8px; margin: 20px 0;">
            <div style="font-weight: 600; font-size: 14px; margin-bottom: 8px;">Worker '${escapeHtml(currentWorkerId)}' is not responding</div>
            <div style="font-size: 12px; color: #fca5a5; font-family: sans-serif; max-width: 600px; margin: 0 auto; line-height: 1.5;">
              ${escapeHtml(data.error || 'Request-Reply timed out.')}
              <div style="margin-top: 12px; color: #cbd5e1; font-size: 11px;">
                Ensure the worker process is running and subscribes to <code>spectra.workers.${escapeHtml(currentWorkerId)}.logs</code> under the Spectra Worker Telemetry Protocol (SWTP).
              </div>
            </div>
          </div>
        `;
      }
      return;
    }

    if (statusEl) {
      statusEl.className = 'pill pill-success';
      statusEl.innerText = (data.status || 'ONLINE').toUpperCase();
    }

    const uptime = data.uptimeSeconds !== undefined ? `${Math.floor(data.uptimeSeconds / 60)}m ${data.uptimeSeconds % 60}s` : 'N/A';
    const uptimeEl = document.getElementById('worker-meta-uptime');
    if (uptimeEl) uptimeEl.innerText = uptime;
    const procEl = document.getElementById('worker-meta-processed');
    if (procEl) procEl.innerText = data.processedEvents !== undefined ? data.processedEvents : '0';
    const errEl = document.getElementById('worker-meta-errors');
    if (errEl) errEl.innerText = data.totalErrors !== undefined ? data.totalErrors : '0';
    const hlcEl = document.getElementById('worker-meta-hlc');
    if (hlcEl) hlcEl.innerText = data.lastEventHlc || 'None';

    if (!data.logs || data.logs.length === 0) {
      if (bodyEl) bodyEl.innerHTML = '<div style="text-align: center; color: var(--text-muted); padding: 40px 0;">No log entries reported by worker yet.</div>';
      return;
    }

    if (bodyEl) {
      bodyEl.innerHTML = data.logs.map(entry => {
        let lvlColor = '#38bdf8'; // INFO
        if (entry.level === 'WARN') lvlColor = '#fbbf24';
        if (entry.level === 'ERROR') lvlColor = '#f87171';

        return `
          <div style="display: flex; gap: 12px; padding: 4px 0; border-bottom: 1px solid #1e293b;">
            <span style="color: #64748b; flex-shrink: 0;">${entry.timestamp ? entry.timestamp.slice(11, 23) : ''}</span>
            <span style="color: ${lvlColor}; font-weight: 600; width: 55px; flex-shrink: 0;">[${entry.level || 'LOG'}]</span>
            <span style="color: #e2e8f0; word-break: break-word;">${escapeHtml(entry.message || '')}</span>
          </div>
        `;
      }).join('');
    }

  } catch (err) {
    if (bodyEl) bodyEl.innerHTML = `<div style="color: #f87171; padding: 20px;">Failed to fetch worker logs: ${escapeHtml(err.message)}</div>`;
  } finally {
    if (btn) {
      btn.innerText = '🔄 Refresh';
      btn.disabled = false;
    }
  }
}
