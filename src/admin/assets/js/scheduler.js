// =========================================================================
// SpectraGQL Admin - Scheduled Mutations, Universal cURL / Crontab & Dkron
// =========================================================================

let cachedSchedulerStatus = null;
let cachedSchedules = [];
let builderCurrentOp = '';
let builderCurrentMode = 'Async';
let currentCmdFormat = 'curl-single';
let builderCurrentStep = 1;

function goToBuilderStep(step) {
  builderCurrentStep = step;
  const p1 = document.getElementById('builder-pane-step-1');
  const p2 = document.getElementById('builder-pane-step-2');
  const p3 = document.getElementById('builder-pane-step-3');

  if (p1) p1.style.display = step === 1 ? 'flex' : 'none';
  if (p2) p2.style.display = step === 2 ? 'flex' : 'none';
  if (p3) p3.style.display = step === 3 ? 'flex' : 'none';

  for (let i = 1; i <= 3; i++) {
    const btn = document.getElementById(`builder-step-btn-${i}`);
    if (btn) {
      btn.classList.toggle('active', i === step);
      btn.classList.toggle('completed', i < step);
    }
  }

  const prevBtn = document.getElementById('btn-builder-prev-step');
  const nextBtn = document.getElementById('btn-builder-next-step');
  if (prevBtn) prevBtn.style.display = step > 1 ? 'inline-flex' : 'none';
  if (nextBtn) {
    if (step < 3) {
      nextBtn.style.display = 'inline-flex';
      nextBtn.innerText = 'Next Step ▶';
    } else {
      nextBtn.style.display = 'none';
    }
  }
}

function navBuilderStep(delta) {
  const next = Math.max(1, Math.min(3, builderCurrentStep + delta));
  goToBuilderStep(next);
}

if (typeof window !== 'undefined') {
  window.goToBuilderStep = goToBuilderStep;
  window.navBuilderStep = navBuilderStep;
}

function openSchedulesModal() {
  const modal = document.getElementById('schedules-modal');
  if (!modal) return;
  modal.style.display = 'flex';
  loadSchedulesData();
}

function closeSchedulesModal() {
  const modal = document.getElementById('schedules-modal');
  if (modal) modal.style.display = 'none';
}

function toggleSchedulesModal() {
  const modal = document.getElementById('schedules-modal');
  if (!modal) return;
  if (modal.style.display === 'flex') closeSchedulesModal();
  else openSchedulesModal();
}

async function loadSchedulesData() {
  try {
    const statusData = await fetchJSON('/admin/api/v1/scheduler');
    if (statusData) {
      cachedSchedulerStatus = statusData;
      renderSchedulerStatusUI();
    }
    if (cachedSchedulerStatus && cachedSchedulerStatus.enabled && cachedSchedulerStatus.available) {
      const schedulesData = await fetchJSON('/admin/api/v1/schedules');
      if (Array.isArray(schedulesData)) {
        cachedSchedules = schedulesData;
        renderSchedulesTable(cachedSchedules);
        const badge = document.getElementById('header-schedules-badge');
        if (badge) {
          badge.innerText = cachedSchedules.length;
          badge.style.display = cachedSchedules.length > 0 ? 'inline-block' : 'none';
        }
      }
    } else {
      cachedSchedules = [];
      renderSchedulesTable([]);
      const badge = document.getElementById('header-schedules-badge');
      if (badge) badge.style.display = 'none';
    }
  } catch (err) {
    console.error('Failed to load schedules data:', err);
  }
}

function renderSchedulerStatusUI() {
  const pill = document.getElementById('scheduler-status-pill');
  const targetInfo = document.getElementById('scheduler-target-info');
  const dkronBtn = document.getElementById('btn-schedule-dkron-submit');
  const dkronHint = document.getElementById('schedule-dkron-hint');

  if (!cachedSchedulerStatus || !cachedSchedulerStatus.enabled) {
    if (pill) {
      pill.innerText = 'Disabled';
      pill.style.background = 'rgba(100, 116, 139, 0.15)';
      pill.style.color = '#94a3b8';
      pill.style.borderColor = 'rgba(100, 116, 139, 0.3)';
    }
    if (targetInfo) targetInfo.innerText = 'Run with Docker Compose companion to enable Dkron';
    if (dkronBtn) dkronBtn.disabled = true;
    if (dkronHint) {
      dkronHint.innerText = 'Dkron companion disabled in spectra.toml (set [scheduler] enabled = true).';
      dkronHint.style.display = 'block';
    }
    return;
  }

  if (cachedSchedulerStatus.available) {
    if (pill) {
      pill.innerText = `Connected (${cachedSchedulerStatus.url})`;
      pill.style.background = 'rgba(16, 185, 129, 0.15)';
      pill.style.color = '#10b981';
      pill.style.borderColor = 'rgba(16, 185, 129, 0.4)';
    }
    if (targetInfo) {
      targetInfo.innerText = `Target Gateway: ${cachedSchedulerStatus.target_gateway_url}`;
    }
    if (dkronBtn) dkronBtn.disabled = false;
    if (dkronHint) dkronHint.style.display = 'none';
  } else {
    if (pill) {
      pill.innerText = `Unreachable (${cachedSchedulerStatus.url})`;
      pill.style.background = 'rgba(239, 68, 68, 0.15)';
      pill.style.color = '#ef4444';
      pill.style.borderColor = 'rgba(239, 68, 68, 0.4)';
    }
    if (targetInfo) {
      targetInfo.innerText = 'Dkron endpoint not responding. Check docker container.';
    }
    if (dkronBtn) dkronBtn.disabled = true;
    if (dkronHint) {
      dkronHint.innerText = `Dkron companion unreachable at ${cachedSchedulerStatus.url}. Start via docker compose.`;
      dkronHint.style.display = 'block';
    }
  }
}

function filterSchedulesList(query) {
  const q = (query || '').toLowerCase().trim();
  if (!q) {
    renderSchedulesTable(cachedSchedules);
    return;
  }
  const filtered = cachedSchedules.filter(s =>
    (s.name && s.name.toLowerCase().includes(q)) ||
    (s.schedule && s.schedule.toLowerCase().includes(q)) ||
    (s.target_url && s.target_url.toLowerCase().includes(q))
  );
  renderSchedulesTable(filtered);
}

function renderSchedulesTable(schedules) {
  const tbody = document.getElementById('schedules-table-body');
  if (!tbody) return;

  if (!schedules || schedules.length === 0) {
    tbody.innerHTML = `
      <tr>
        <td colspan="7" style="padding: 36px 20px; text-align: center; color: var(--text-muted);">
          <div style="font-size: 24px; margin-bottom: 8px;">⏱️</div>
          <div style="font-size: 13px; font-weight: 600; color: var(--text-bright);">No Scheduled Jobs Registered</div>
          <div style="font-size: 12px; margin-top: 4px; color: var(--text-muted); max-width: 460px; margin-left: auto; margin-right: auto;">
            Use the Mutation Builder to configure recurring GraphQL mutations with Dkron, or copy cURL/Crontab commands for external execution.
          </div>
          <button class="btn btn-sm" onclick="openScheduleModal()" style="margin-top: 14px; background: rgba(168, 85, 247, 0.2); color: #c084fc; border: 1px solid rgba(168, 85, 247, 0.4); font-weight: 600; padding: 5px 14px;">⏱️ Build &amp; Schedule Mutation</button>
        </td>
      </tr>
    `;
    return;
  }

  tbody.innerHTML = schedules.map(s => {
    const isSuccess = s.last_status === 'success';
    const isError = s.last_status && s.last_status !== 'success';
    let statusPill = `<span class="pill" style="background: rgba(100, 116, 139, 0.15); color: #94a3b8;">SCHEDULED</span>`;
    if (s.disabled) {
      statusPill = `<span class="pill" style="background: rgba(239, 68, 68, 0.15); color: #ef4444;">DISABLED</span>`;
    } else if (isSuccess) {
      statusPill = `<span class="pill" style="background: rgba(16, 185, 129, 0.15); color: #10b981;">SUCCESS</span>`;
    } else if (isError) {
      statusPill = `<span class="pill" style="background: rgba(239, 68, 68, 0.15); color: #ef4444;">FAILED</span>`;
    }

    const nextRun = s.next_run ? escapeHtml(s.next_run) : '<span style="color: var(--text-muted); font-style: italic;">—</span>';
    const runsText = `<span style="color: #10b981;">${s.success_count || 0}</span> / <span style="color: #ef4444;">${s.error_count || 0}</span>`;

    return `
      <tr style="border-bottom: 1px solid #21262d;">
        <td style="padding: 10px 14px;">
          <div style="font-weight: 700; color: var(--text-bright);">${escapeHtml(s.name)}</div>
          <div style="font-size: 11px; color: var(--text-muted); font-family: ui-monospace, monospace;">TZ: ${escapeHtml(s.timezone || 'UTC')}</div>
        </td>
        <td style="padding: 10px 14px;">
          <code style="background: #0b1120; border: 1px solid #30363d; padding: 2px 6px; border-radius: 4px; color: #00F0FF; font-size: 12px;">${escapeHtml(s.schedule)}</code>
        </td>
        <td style="padding: 10px 14px; max-width: 200px; overflow: hidden; text-overflow: ellipsis; white-space: nowrap;">
          <span style="font-size: 11.5px; font-family: ui-monospace, monospace; color: var(--text-muted);" title="${escapeHtml(s.target_url)}">${escapeHtml(s.target_url)}</span>
        </td>
        <td style="padding: 10px 14px; font-size: 12px; color: var(--text); white-space: nowrap;">
          ${nextRun}
        </td>
        <td style="padding: 10px 14px; font-size: 12px; white-space: nowrap;">
          ${runsText}
        </td>
        <td style="padding: 10px 14px; white-space: nowrap;">
          ${statusPill}
        </td>
        <td style="padding: 10px 14px; text-align: right; white-space: nowrap;">
          <div style="display: inline-flex; gap: 6px;">
            <button class="btn btn-sm" onclick="triggerRunJob('${escapeHtml(s.name)}')" title="Trigger immediate execution" style="padding: 3px 8px; font-size: 11px; background: rgba(56, 189, 248, 0.1); color: #38bdf8; border-color: rgba(56, 189, 248, 0.3);">
              ▶ Run Now
            </button>
            <button class="btn btn-sm" onclick="deleteScheduleJob('${escapeHtml(s.name)}')" title="Delete scheduled job" style="padding: 3px 8px; font-size: 11px; background: rgba(239, 68, 68, 0.1); color: #ef4444; border-color: rgba(239, 68, 68, 0.3);">
              🗑️
            </button>
          </div>
        </td>
      </tr>
    `;
  }).join('');
}

async function triggerRunJob(jobName) {
  try {
    const res = await fetch(`/admin/api/v1/schedules/${encodeURIComponent(jobName)}/run`, {
      method: 'POST',
      headers: getAuthHeaders()
    });
    if (!res.ok) {
      const err = await res.json().catch(() => ({}));
      showToast(`❌ Failed to trigger ${jobName}: ${err.error || res.statusText}`, 'error');
      return;
    }
    showToast(`🚀 Triggered job '${jobName}' successfully`, 'success');
    await loadSchedulesData();
  } catch (err) {
    showToast(`❌ Network error triggering job: ${err.message}`, 'error');
  }
}

async function deleteScheduleJob(jobName) {
  if (!confirm(`Are you sure you want to delete scheduled job "${jobName}"?`)) return;
  try {
    const res = await fetch(`/admin/api/v1/schedules/${encodeURIComponent(jobName)}`, {
      method: 'DELETE',
      headers: getAuthHeaders()
    });
    if (!res.ok) {
      const err = await res.json().catch(() => ({}));
      showToast(`❌ Failed to delete ${jobName}: ${err.error || res.statusText}`, 'error');
      return;
    }
    showToast(`🗑️ Scheduled job '${jobName}' deleted`, 'info');
    await loadSchedulesData();
  } catch (err) {
    showToast(`❌ Network error deleting job: ${err.message}`, 'error');
  }
}


function openNewTokenFromBuilder() {
  window.open('/admin/security#tokens', '_blank', 'noopener,noreferrer');
}

function onRememberSecretChange(checked) {
  if (!checked) {
    localStorage.removeItem('spectra_last_token_secret');
  } else {
    const secretInput = document.getElementById('builder-token-secret');
    if (secretInput && secretInput.value.trim()) {
      localStorage.setItem('spectra_last_token_secret', secretInput.value.trim());
    }
  }
}

function populateBuilderTokens() {
  const tokenSelect = document.getElementById('builder-token-select');
  const compatInfo = document.getElementById('builder-token-compatibility-info');
  if (!tokenSelect) return;

  const currentVal = tokenSelect.value;
  const activeTokens = (cachedTokens || []).filter(t => !t.revoked);
  let compatibleCount = 0;
  let options = `<option value="">Anonymous / No Token</option>`;

  for (const t of activeTokens) {
    const ops = t.allowed_operations || [];
    const isCompatible = ops.includes('*') || (builderCurrentOp && ops.includes(builderCurrentOp));
    const allowed = ops.join(', ') || '*';
    const appTag = t.app_id ? ` [${escapeHtml(t.app_id)}]` : '';

    if (isCompatible) {
      compatibleCount++;
      options += `<option value="${escapeHtml(t.id)}">🔑 ${escapeHtml(t.name)}${appTag} (Scope: ${escapeHtml(allowed)})</option>`;
    } else {
      options += `<option value="${escapeHtml(t.id)}" disabled style="color: #64748b; background: #161b22;">🚫 ${escapeHtml(t.name)}${appTag} — (Missing '${escapeHtml(builderCurrentOp)}' scope)</option>`;
    }
  }
  tokenSelect.innerHTML = options;

  // Restore selection if still compatible, otherwise fall back to anonymous
  if (currentVal) {
    const stillCompatible = activeTokens.find(t => t.id === currentVal && ((t.allowed_operations || []).includes('*') || (t.allowed_operations || []).includes(builderCurrentOp)));
    if (stillCompatible) {
      tokenSelect.value = currentVal;
    } else {
      tokenSelect.value = "";
    }
  } else {
    tokenSelect.value = "";
  }

  if (compatInfo) {
    if (activeTokens.length === 0) {
      compatInfo.innerHTML = `No service tokens active. Generate one or execute as Anonymous.`;
    } else if (compatibleCount === 0) {
      compatInfo.innerHTML = `<span style="color: #f59e0b;">⚠️ None of the ${activeTokens.length} active service tokens have permissions for <code>${escapeHtml(builderCurrentOp)}</code>. Generate a new token or use Anonymous.</span>`;
    } else {
      compatInfo.innerHTML = `<span style="color: #10b981;">✓ ${compatibleCount} of ${activeTokens.length} token(s) are authorized for <code>${escapeHtml(builderCurrentOp)}</code>.</span>`;
    }
  }

  onBuilderTokenSelectChange(tokenSelect.value);
}

function onBuilderTokenSelectChange(val) {
  const secretContainer = document.getElementById('builder-secret-container');
  const anonInfo = document.getElementById('builder-anonymous-info');
  if (secretContainer) {
    secretContainer.style.display = val ? 'block' : 'none';
  }
  if (anonInfo) {
    anonInfo.style.display = val ? 'none' : 'block';
  }
  updateBuilderPreviews();
}

function setBuilderCronExpr(expr) {
  const cronInput = document.getElementById('builder-cron-input');
  const cronPreset = document.getElementById('builder-cron-preset-select');
  if (cronInput) cronInput.value = expr;
  if (cronPreset) {
    const hasOpt = Array.from(cronPreset.options).some(o => o.value === expr);
    cronPreset.value = hasOpt ? expr : 'custom';
  }
  updateBuilderJobName();
  updateBuilderPreviews();
}


async function openScheduleModal(opName = '', mode = '') {
  const modal = document.getElementById('mutation-schedule-modal');
  if (!modal) return;
  if (!cachedTokens || cachedTokens.length === 0) {
    await loadTokensList().catch(() => {});
  }
  initMutationScheduleBuilder(opName, mode);
  modal.style.display = 'flex';
  goToBuilderStep(1);
}

function closeScheduleModal() {
  const modal = document.getElementById('mutation-schedule-modal');
  if (modal) modal.style.display = 'none';
}

function toggleScheduleModal() {
  const modal = document.getElementById('mutation-schedule-modal');
  if (!modal) return;
  if (modal.style.display === 'flex') closeScheduleModal();
  else openScheduleModal();
}

function initMutationScheduleBuilder(opName = '', mode = '') {
  if (!opName) {
    if (cachedSchema && cachedSchema.mutations && cachedSchema.mutations.length > 0) {
      opName = cachedSchema.mutations[0].field_name;
      mode = cachedSchema.mutations[0].mode || 'Async';
    } else if (cachedRoutes && cachedRoutes.routes && cachedRoutes.routes.length > 0) {
      opName = cachedRoutes.routes[0].operation;
      mode = cachedRoutes.routes[0].mode || 'Async';
    } else {
      opName = 'executeJob';
      mode = 'Async';
    }
  }

  builderCurrentOp = opName;
  builderCurrentMode = mode || 'Async';

  const opSelect = document.getElementById('builder-op-select');
  if (opSelect) {
    const allOps = new Set();
    if (cachedSchema && cachedSchema.mutations) {
      cachedSchema.mutations.forEach(m => allOps.add(m.field_name));
    }
    if (cachedRoutes && cachedRoutes.routes) {
      cachedRoutes.routes.forEach(r => allOps.add(r.operation));
    }
    allOps.add(builderCurrentOp);

    opSelect.innerHTML = Array.from(allOps).sort().map(op => {
      return `<option value="${escapeHtml(op)}" ${op === builderCurrentOp ? 'selected' : ''}>${escapeHtml(op)}</option>`;
    }).join('');
  }

  const badgeOp = document.getElementById('builder-op-badge');
  if (badgeOp) badgeOp.innerText = builderCurrentOp;

  const badgeMode = document.getElementById('builder-mode-badge');
  if (badgeMode) {
    const isAsync = builderCurrentMode === 'Async' || builderCurrentMode === 'B';
    badgeMode.innerText = isAsync ? '🚀 Async (Mode B)' : '🔀 Sync (Mode A)';
    badgeMode.className = isAsync ? 'pill pill-mode-b' : 'pill pill-strangled';
  }

  populateBuilderTokens();

  const secretInput = document.getElementById('builder-token-secret');
  if (secretInput) {
    secretInput.value = localStorage.getItem('spectra_last_token_secret') || '';
  }

  setBuilderPreset('watermark');

  const targetInput = document.getElementById('builder-target-url');
  if (targetInput) {
    if (cachedSchedulerStatus && cachedSchedulerStatus.target_gateway_url) {
      targetInput.value = cachedSchedulerStatus.target_gateway_url;
    } else {
      targetInput.value = `${window.location.origin}/graphql`;
    }
  }

  const cronPresetSelect = document.getElementById('builder-cron-preset-select');
  const cronInput = document.getElementById('builder-cron-input');
  if (cronPresetSelect) cronPresetSelect.value = '0 21 * * *';
  if (cronInput) cronInput.value = '0 21 * * *';

  updateBuilderJobName();

  const testBox = document.getElementById('builder-test-result');
  if (testBox) testBox.style.display = 'none';

  goToBuilderStep(1);
  updateBuilderPreviews();
}

function onBuilderOpChange(newOp) {
  builderCurrentOp = newOp;
  const matched = (cachedSchema && cachedSchema.mutations)
    ? cachedSchema.mutations.find(m => m.field_name === newOp)
    : null;
  if (matched && matched.mode) {
    builderCurrentMode = matched.mode;
  }
  const badgeOp = document.getElementById('builder-op-badge');
  if (badgeOp) badgeOp.innerText = builderCurrentOp;

  const badgeMode = document.getElementById('builder-mode-badge');
  if (badgeMode) {
    const isAsync = builderCurrentMode === 'Async' || builderCurrentMode === 'B';
    badgeMode.innerText = isAsync ? '🚀 Async (Mode B)' : '🔀 Sync (Mode A)';
    badgeMode.className = isAsync ? 'pill pill-mode-b' : 'pill pill-strangled';
  }

  populateBuilderTokens();
  setBuilderPreset('watermark');
  updateBuilderJobName();
  updateBuilderPreviews();
}


function onBuilderCronPresetChange(val) {
  const cronInput = document.getElementById('builder-cron-input');
  if (cronInput && val !== 'custom') {
    cronInput.value = val;
  }
  updateBuilderJobName();
  updateBuilderPreviews();
}

function setBuilderPreset(preset) {
  const queryEl = document.getElementById('builder-query-textarea');
  const varsEl = document.getElementById('builder-vars-textarea');
  const op = builderCurrentOp || 'recordOperation';
  const isAsync = builderCurrentMode === 'Async' || builderCurrentMode === 'B';

  const btnWatermark = document.getElementById('btn-preset-watermark');
  const btnRelative = document.getElementById('btn-preset-relative');
  const btnCustom = document.getElementById('btn-preset-custom');

  btnWatermark?.classList.toggle('btn-active', preset === 'watermark');
  btnRelative?.classList.toggle('btn-active', preset === 'relative');
  btnCustom?.classList.toggle('btn-active', preset === 'custom');

  if (preset === 'watermark') {
    if (queryEl) {
      queryEl.value = isAsync
        ? `mutation Run${capitalize(op)} {\n  ${op} {\n    receiptId\n    status\n  }\n}`
        : `mutation Run${capitalize(op)} {\n  ${op} {\n    success\n  }\n}`;
    }
    if (varsEl) {
      varsEl.value = '{}';
    }
  } else if (preset === 'relative') {
    if (queryEl) {
      queryEl.value = isAsync
        ? `mutation Run${capitalize(op)}($lookback_days: Int, $dry_run: Boolean) {\n  ${op}(lookback_days: $lookback_days, dry_run: $dry_run) {\n    receiptId\n    status\n  }\n}`
        : `mutation Run${capitalize(op)}($lookback_days: Int, $dry_run: Boolean) {\n  ${op}(lookback_days: $lookback_days, dry_run: $dry_run) {\n    success\n  }\n}`;
    }
    if (varsEl) {
      varsEl.value = JSON.stringify({ lookback_days: 30, dry_run: false }, null, 2);
    }
  } else if (preset === 'custom') {
    if (queryEl) {
      queryEl.value = `mutation Run${capitalize(op)}($input: JSON) {\n  ${op}(input: $input) {\n    receiptId\n  }\n}`;
    }
    if (varsEl) {
      varsEl.value = JSON.stringify({ input: { limit: 100 } }, null, 2);
    }
  }
  updateBuilderPreviews();
}

function setCmdFormat(fmt) {
  currentCmdFormat = fmt;
  const tabSingle = document.getElementById('builder-tab-curl-single');
  const tabMulti = document.getElementById('builder-tab-curl-multi');
  const tabCrontab = document.getElementById('builder-tab-crontab');

  tabSingle?.classList.toggle('active', fmt === 'curl-single');
  tabMulti?.classList.toggle('active', fmt === 'curl-multi');
  tabCrontab?.classList.toggle('active', fmt === 'crontab');

  updateBuilderPreviews();
}

function updateBuilderJobName() {
  const jobNameInput = document.getElementById('builder-job-name');
  if (jobNameInput) {
    const op = toKebabCase(builderCurrentOp || 'job');
    const cron = document.getElementById('builder-cron-input')?.value || 'nightly';
    let freq = 'nightly';
    if (cron.includes('*/5')) freq = '5m';
    else if (cron.includes('*/15')) freq = '15m';
    else if (cron.startsWith('0 *')) freq = 'hourly';
    else if (cron === '0 0 * * *') freq = 'midnight';
    jobNameInput.value = `spectra-${op}-${freq}`;
  }
}

function describeCron(expr) {
  const e = (expr || '').trim();
  if (e === '0 21 * * *') return 'At 21:00 UTC (9:00 PM) every day';
  if (e === '0 0 * * *') return 'At midnight (00:00 UTC) every day';
  if (e === '0 * * * *') return 'At the top of every hour (:00)';
  if (e === '*/15 * * * *') return 'Every 15 minutes';
  if (e === '*/5 * * * *') return 'Every 5 minutes';
  if (e === '* * * * *' || e === '*/1 * * * *') return 'Every single minute';
  return `Custom cron: ${e}`;
}

function toKebabCase(str) {
  return (str || '')
    .replace(/([a-z])([A-Z])/g, '$1-$2')
    .toLowerCase()
    .replace(/[^a-z0-9-]/g, '-')
    .replace(/^-+|-+$/g, '');
}

function capitalize(s) {
  return s ? s.charAt(0).toUpperCase() + s.slice(1) : '';
}

function updateBuilderPreviews() {
  const queryEl = document.getElementById('builder-query-textarea');
  const varsEl = document.getElementById('builder-vars-textarea');
  const varsStatus = document.getElementById('builder-vars-status');
  const secretInput = document.getElementById('builder-token-secret');
  const targetUrlInput = document.getElementById('builder-target-url');
  const cronInput = document.getElementById('builder-cron-input');
  const cronDesc = document.getElementById('builder-cron-desc');
  const previewBox = document.getElementById('builder-cmd-preview');

  const query = queryEl ? queryEl.value.trim() : '';
  const varsStr = varsEl ? varsEl.value.trim() : '{}';
  const secret = secretInput ? secretInput.value.trim() : '';
  const targetUrl = targetUrlInput ? targetUrlInput.value.trim() : 'http://localhost:8000/graphql';
  const cron = cronInput ? cronInput.value.trim() : '0 21 * * *';

  if (cronDesc) {
    cronDesc.innerText = describeCron(cron);
  }

  let parsedVars = {};
  let varsValid = true;
  if (varsStr) {
    try {
      parsedVars = JSON.parse(varsStr);
      if (varsStatus) {
        varsStatus.innerText = '✓ Valid JSON';
        varsStatus.style.color = '#10b981';
      }
    } catch (e) {
      varsValid = false;
      if (varsStatus) {
        varsStatus.innerText = '⚠️ Invalid JSON syntax';
        varsStatus.style.color = '#ef4444';
      }
    }
  }

  const payloadObj = { query: query };
  if (varsStr && Object.keys(parsedVars).length > 0) {
    payloadObj.variables = parsedVars;
  }
  const compactPayload = JSON.stringify(payloadObj);
  const escapedPayload = compactPayload.replace(/'/g, "'\\''");

  const tokenSelect = document.getElementById('builder-token-select');
  const selectedTokenId = tokenSelect ? tokenSelect.value : '';
  const isAnonymous = !selectedTokenId;

  let authHeaderPart = '';
  let authHeaderPartMulti = '';

  if (!isAnonymous) {
    const bearerVal = secret ? secret : 'YOUR_SERVICE_TOKEN';
    authHeaderPart = ` -H "Authorization: Bearer ${bearerVal}"`;
    authHeaderPartMulti = `  -H "Authorization: Bearer ${bearerVal}" \\\n`;
  }

  let commandText = '';
  if (currentCmdFormat === 'curl-single') {
    commandText = `curl -s -X POST "${targetUrl}" -H "Content-Type: application/json"${authHeaderPart} -d '${escapedPayload}'`;
  } else if (currentCmdFormat === 'curl-multi') {
    if (isAnonymous) {
      commandText = `curl -s -X POST "${targetUrl}" \\\n  -H "Content-Type: application/json" \\\n  -d '${escapedPayload}'`;
    } else {
      commandText = `curl -s -X POST "${targetUrl}" \\\n  -H "Content-Type: application/json" \\\n${authHeaderPartMulti}  -d '${escapedPayload}'`;
    }
  } else if (currentCmdFormat === 'crontab') {
    commandText = `${cron} curl -s -S -X POST "${targetUrl}" -H "Content-Type: application/json"${authHeaderPart} -d '${escapedPayload}' >/dev/null 2>&1`;
  }

  if (previewBox) {
    previewBox.innerText = commandText;
  }

  const dkronBtn = document.getElementById('btn-schedule-dkron-submit');
  const dkronHint = document.getElementById('schedule-dkron-hint');
  const isDkronReady = cachedSchedulerStatus && cachedSchedulerStatus.enabled && cachedSchedulerStatus.available;
  if (dkronBtn) {
    dkronBtn.disabled = !isDkronReady || !varsValid;
    if (!isDkronReady) {
      dkronBtn.style.opacity = '0.4';
      dkronBtn.style.cursor = 'not-allowed';
      if (!cachedSchedulerStatus || !cachedSchedulerStatus.enabled) {
        dkronBtn.title = 'Dkron scheduler is disabled in spectra.toml ([scheduler] enabled = false)';
      } else {
        dkronBtn.title = `Dkron companion unreachable at ${cachedSchedulerStatus.url}`;
      }
    } else {
      dkronBtn.style.opacity = '1';
      dkronBtn.style.cursor = 'pointer';
      dkronBtn.title = 'Schedule recurring mutation with Dkron companion';
    }
  }
  if (dkronHint) {
    if (!cachedSchedulerStatus || !cachedSchedulerStatus.enabled) {
      dkronHint.innerText = 'Dkron scheduler disabled. Enable in spectra.toml or use cURL/Crontab.';
    } else if (!cachedSchedulerStatus.available) {
      dkronHint.innerText = `Dkron companion unreachable at ${cachedSchedulerStatus.url}. Start via docker compose.`;
    } else {
      dkronHint.innerText = `Ready to register with Dkron companion at ${cachedSchedulerStatus.url}`;
    }
  }
}

function copyGeneratedCommand() {
  const previewBox = document.getElementById('builder-cmd-preview');
  if (!previewBox) return;
  const text = previewBox.innerText;
  if (!text) return;

  navigator.clipboard.writeText(text).then(() => {
    const copyBtn = document.getElementById('btn-builder-copy-cmd');
    if (copyBtn) {
      const origText = copyBtn.innerText;
      copyBtn.innerText = '✓ Copied!';
      setTimeout(() => { copyBtn.innerText = origText; }, 2000);
    }
    showToast('📋 Command copied to clipboard', 'info');
  }).catch(err => {
    console.error('Clipboard copy failed:', err);
    showToast('Failed to copy to clipboard', 'error');
  });
}

async function testRunAdHocMutation() {
  const queryEl = document.getElementById('builder-query-textarea');
  const varsEl = document.getElementById('builder-vars-textarea');
  const secretInput = document.getElementById('builder-token-secret');
  const targetUrlInput = document.getElementById('builder-target-url');
  const testBox = document.getElementById('builder-test-result');
  const statusPill = document.getElementById('builder-test-status-pill');
  const latencyEl = document.getElementById('builder-test-latency');
  const receiptEl = document.getElementById('builder-test-receipt-id');
  const outputBody = document.getElementById('builder-test-output-body');
  const btnRun = document.getElementById('btn-builder-test-run');

  if (!queryEl || !targetUrlInput) return;

  let parsedVars = {};
  if (varsEl && varsEl.value.trim()) {
    try {
      parsedVars = JSON.parse(varsEl.value.trim());
    } catch (e) {
      showToast('❌ Invalid JSON in Variables field', 'error');
      return;
    }
  }

  const payload = { query: queryEl.value.trim() };
  if (Object.keys(parsedVars).length > 0) {
    payload.variables = parsedVars;
  }

  const headers = { 'Content-Type': 'application/json' };
  const tokenSelect = document.getElementById('builder-token-select');
  const selectedTokenId = tokenSelect ? tokenSelect.value : '';
  const secret = secretInput ? secretInput.value.trim() : '';
  if (selectedTokenId && secret) {
    headers['Authorization'] = `Bearer ${secret}`;
  }

  if (testBox) testBox.style.display = 'block';
  if (statusPill) {
    statusPill.innerText = 'Running...';
    statusPill.style.background = 'rgba(56, 189, 248, 0.15)';
    statusPill.style.color = '#38bdf8';
  }
  if (outputBody) outputBody.innerText = 'Sending POST request to gateway...';
  if (btnRun) { btnRun.disabled = true; btnRun.innerText = '⏳ Executing...'; }

  const startTime = performance.now();
  try {
    const res = await fetch(targetUrlInput.value.trim(), {
      method: 'POST',
      headers: headers,
      body: JSON.stringify(payload)
    });
    const elapsed = Math.round(performance.now() - startTime);

    if (latencyEl) latencyEl.innerText = `${elapsed} ms`;

    let data;
    const text = await res.text();
    try {
      data = JSON.parse(text);
    } catch (_) {
      data = text;
    }

    if (res.ok) {
      if (statusPill) {
        statusPill.innerText = `HTTP ${res.status} ${res.statusText || 'OK'}`;
        statusPill.style.background = 'rgba(16, 185, 129, 0.15)';
        statusPill.style.color = '#10b981';
      }

      let receiptId = null;
      if (data && typeof data === 'object') {
        if (data.data) {
          const firstVal = Object.values(data.data)[0];
          if (firstVal && typeof firstVal === 'object' && firstVal.receiptId) {
            receiptId = firstVal.receiptId;
          }
        }
        if (!receiptId && data.receiptId) {
          receiptId = data.receiptId;
        }
      }

      if (receiptEl) {
        if (receiptId) {
          receiptEl.innerText = `UUIDv7 Receipt: ${receiptId}`;
          receiptEl.style.display = 'inline-block';
        } else {
          receiptEl.style.display = 'none';
        }
      }

      if (outputBody) {
        outputBody.innerText = typeof data === 'object' ? JSON.stringify(data, null, 2) : data;
      }
      showToast(`🚀 Mutation executed successfully (${elapsed}ms)`, 'success');
    } else {
      if (statusPill) {
        statusPill.innerText = `HTTP ${res.status} ${res.statusText || 'Error'}`;
        statusPill.style.background = 'rgba(239, 68, 68, 0.15)';
        statusPill.style.color = '#ef4444';
      }
      if (receiptEl) receiptEl.style.display = 'none';
      if (outputBody) {
        outputBody.innerText = typeof data === 'object' ? JSON.stringify(data, null, 2) : data;
      }
      showToast(`⚠️ Request returned HTTP ${res.status}`, 'warning');
    }
  } catch (err) {
    const elapsed = Math.round(performance.now() - startTime);
    if (latencyEl) latencyEl.innerText = `${elapsed} ms`;
    if (statusPill) {
      statusPill.innerText = 'Network Error';
      statusPill.style.background = 'rgba(239, 68, 68, 0.15)';
      statusPill.style.color = '#ef4444';
    }
    if (receiptEl) receiptEl.style.display = 'none';
    if (outputBody) outputBody.innerText = `Failed to connect to gateway at ${targetUrlInput.value}: ${err.message}`;
    showToast(`❌ Network error: ${err.message}`, 'error');
  } finally {
    if (btnRun) { btnRun.disabled = false; btnRun.innerText = '🚀 Test Run Now'; }
  }
}

async function submitScheduleToDkron() {
  const jobNameInput = document.getElementById('builder-job-name');
  const cronInput = document.getElementById('builder-cron-input');
  const targetUrlInput = document.getElementById('builder-target-url');
  const queryEl = document.getElementById('builder-query-textarea');
  const varsEl = document.getElementById('builder-vars-textarea');
  const secretInput = document.getElementById('builder-token-secret');
  const btnSubmit = document.getElementById('btn-schedule-dkron-submit');

  const jobName = jobNameInput ? jobNameInput.value.trim() : '';
  if (!jobName) {
    showToast('❌ Job name is required', 'error');
    jobNameInput?.focus();
    return;
  }

  const schedule = cronInput ? cronInput.value.trim() : '';
  if (!schedule) {
    showToast('❌ Schedule (cron expression) is required', 'error');
    cronInput?.focus();
    return;
  }

  const tokenSelect = document.getElementById('builder-token-select');
  const selectedTokenId = tokenSelect ? tokenSelect.value : '';
  const secret = secretInput ? secretInput.value.trim() : '';

  if (selectedTokenId && !secret) {
    showToast('⚠️ Please enter the Token Secret in Step 2 to register with Dkron', 'warning');
    goToBuilderStep(2);
    secretInput?.focus();
    return;
  }

  let parsedVars = {};
  if (varsEl && varsEl.value.trim()) {
    try {
      parsedVars = JSON.parse(varsEl.value.trim());
    } catch (e) {
      showToast('❌ Invalid JSON in Variables field', 'error');
      return;
    }
  }

  const payload = { query: queryEl ? queryEl.value.trim() : '' };
  if (Object.keys(parsedVars).length > 0) {
    payload.variables = parsedVars;
  }
  const bodyJson = JSON.stringify(payload);

  const headers = {};
  if (selectedTokenId && secret) {
    headers['Authorization'] = `Bearer ${secret}`;
    if (document.getElementById('builder-remember-secret')?.checked) {
      localStorage.setItem('spectra_last_token_secret', secret);
    }
  }

  const reqBody = {
    name: jobName,
    schedule: schedule,
    timezone: 'UTC',
    target_url: targetUrlInput ? targetUrlInput.value.trim() : undefined,
    method: 'POST',
    headers: headers,
    body: bodyJson,
    disabled: false
  };


  if (btnSubmit) { btnSubmit.disabled = true; btnSubmit.innerText = '⏳ Scheduling...'; }
  try {
    const res = await fetch('/admin/api/v1/schedules', {
      method: 'POST',
      headers: getAuthHeaders({ 'Content-Type': 'application/json' }),
      body: JSON.stringify(reqBody)
    });

    if (!res.ok) {
      const err = await res.json().catch(() => ({}));
      showToast(`❌ Failed to register job: ${err.message || err.error || res.statusText}`, 'error');
      return;
    }

    showToast(`✅ Job "${jobName}" scheduled with Dkron companion!`, 'success');
    closeScheduleModal();
    openSchedulesModal();
  } catch (err) {
    showToast(`❌ Network error scheduling job: ${err.message}`, 'error');
  } finally {
    if (btnSubmit) { btnSubmit.disabled = false; btnSubmit.innerText = '⏱️ Schedule with Dkron'; }
  }
}

if (typeof window !== 'undefined') {
  window.goToBuilderStep = goToBuilderStep;
  window.navBuilderStep = navBuilderStep;
  window.openScheduleModal = openScheduleModal;
  window.closeScheduleModal = closeScheduleModal;
  window.toggleScheduleModal = toggleScheduleModal;
  window.openNewTokenFromBuilder = openNewTokenFromBuilder;
  window.onRememberSecretChange = onRememberSecretChange;
  window.populateBuilderTokens = populateBuilderTokens;
  window.onBuilderTokenSelectChange = onBuilderTokenSelectChange;
  window.onBuilderOpChange = onBuilderOpChange;
  window.onBuilderCronPresetChange = onBuilderCronPresetChange;
  window.setBuilderCronExpr = setBuilderCronExpr;
  window.setBuilderPreset = setBuilderPreset;
  window.setCmdFormat = setCmdFormat;
  window.updateBuilderPreviews = updateBuilderPreviews;
  window.copyGeneratedCommand = copyGeneratedCommand;
  window.testRunAdHocMutation = testRunAdHocMutation;
  window.submitScheduleToDkron = submitScheduleToDkron;
}

