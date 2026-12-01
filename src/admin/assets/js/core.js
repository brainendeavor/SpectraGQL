// =========================================================================
// SpectraGQL Admin - Core State, Auth, Utilities & Global Lifecycle
// =========================================================================

let rawTrafficRecords = [];
let currentFilter = 'all';
let selectedAppFilter = 'all';
let knownApps = [];
let expandedRowId = null;
let autoRefreshActive = true;
let refreshTimer = null;

// Route Matrix State
let cachedRoutes = null;
let cachedSchema = null;
let cachedStatus = null;
let matrixSearchQuery = '';
let matrixFilter = 'all';

// Common Utilities
function escapeHtml(str) {
  return (str || '').toString().replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
}

function formatUptime(secs) {
  const h = Math.floor(secs / 3600);
  const m = Math.floor((secs % 3600) / 60);
  const s = secs % 60;
  if (h > 0) return `${h}h ${m}m ${s}s`;
  if (m > 0) return `${m}m ${s}s`;
  return `${s}s`;
}

function getAppBadge(appId) {
  if (!appId || appId === 'default') {
    return '<span class="pill pill-app-default">default</span>';
  }
  let hash = 0;
  for (let i = 0; i < appId.length; i++) {
    hash = ((hash << 5) - hash) + appId.charCodeAt(i);
    hash |= 0;
  }
  const hue = Math.abs(hash) % 360;
  return `<span class="pill" style="background: hsla(${hue}, 70%, 55%, 0.14); color: hsl(${hue}, 80%, 72%); border: 1px solid hsla(${hue}, 70%, 55%, 0.35);">🏢 ${escapeHtml(appId)}</span>`;
}

function showToast(msg, type = 'info') {
  const toast = document.getElementById('toast-notification');
  if (!toast) return;
  toast.innerText = msg;
  toast.style.display = 'block';
  toast.style.opacity = '1';
  if (type === 'success') {
    toast.style.background = '#1b4729';
    toast.style.color = '#3fb950';
    toast.style.border = '1px solid #3fb950';
  } else if (type === 'error') {
    toast.style.background = '#4e1c1c';
    toast.style.color = '#f85149';
    toast.style.border = '1px solid #f85149';
  } else {
    toast.style.background = '#1b2d47';
    toast.style.color = '#58a6ff';
    toast.style.border = '1px solid #58a6ff';
  }
  setTimeout(() => {
    toast.style.opacity = '0';
    setTimeout(() => { toast.style.display = 'none'; }, 300);
  }, 3500);
}

// =========================================================================
// Unified Admin Authentication & Settings Management
// =========================================================================
function getAdminToken() {
  return localStorage.getItem('spectra_admin_token') || sessionStorage.getItem('spectra_admin_token') || '';
}

function isTokenInLocalStorage() {
  return localStorage.getItem('spectra_admin_token') !== null;
}

function setAdminToken(token, useLocal = true) {
  const clean = (token || '').trim();
  if (useLocal) {
    if (clean) localStorage.setItem('spectra_admin_token', clean);
    else localStorage.removeItem('spectra_admin_token');
    sessionStorage.removeItem('spectra_admin_token');
  } else {
    if (clean) sessionStorage.setItem('spectra_admin_token', clean);
    else sessionStorage.removeItem('spectra_admin_token');
    localStorage.removeItem('spectra_admin_token');
  }
  updateAuthUIState();
}

function clearAdminToken() {
  localStorage.removeItem('spectra_admin_token');
  sessionStorage.removeItem('spectra_admin_token');
  updateAuthUIState();
}

function getAuthHeaders(customHeaders = {}) {
  const headers = Object.assign({}, customHeaders);
  const token = getAdminToken();
  if (token) {
    headers['Authorization'] = 'Bearer ' + token;
    headers['x-spectra-admin-token'] = token;
  }
  return headers;
}

async function adminFetch(url, options = {}) {
  const opts = Object.assign({}, options);
  opts.headers = getAuthHeaders(opts.headers);
  const resp = await fetch(url, opts);
  if (resp.status === 401) {
    showToast('⚠️ Unauthorized: Valid SPECTRA_ADMIN_TOKEN required', 'error');
    updateAuthUIState(false);
    openAdminSettingsModal(true);
  }
  return resp;
}

let isGatewayOnline = true;

function setGatewayReachability(online) {
  isGatewayOnline = online;
  const gwBadge = document.getElementById('gateway-status-badge');
  const gwStatusEl = document.getElementById('gateway-status');
  const uptimeEl = document.getElementById('uptime-display');

  if (online) {
    if (gwBadge) {
      gwBadge.className = 'status-badge status-live';
      gwBadge.title = 'Connected to SpectraGQL appliance';
    }
    if (gwStatusEl) {
      const brokerStatus = (cachedStatus && cachedStatus.broker_status) ? cachedStatus.broker_status.toUpperCase() : 'ONLINE';
      gwStatusEl.innerText = brokerStatus;
    }
  } else {
    if (gwBadge) {
      gwBadge.className = 'status-badge status-offline';
      gwBadge.title = 'Disconnected: Unable to reach SpectraGQL appliance (fetch failed)';
    }
    if (gwStatusEl) gwStatusEl.innerText = 'OFFLINE';
    if (uptimeEl) uptimeEl.innerText = 'Uptime: Disconnected';
  }
}

async function fetchJSON(url, options = {}) {
  try {
    const opts = Object.assign({}, options);
    opts.headers = getAuthHeaders(opts.headers);
    const res = await fetch(url, opts);
    if (!res.ok) {
      if (url === '/admin/api/v1/status' || res.status >= 500) {
        setGatewayReachability(false);
      }
      return null;
    }
    setGatewayReachability(true);
    return await res.json();
  } catch (e) {
    console.error('Fetch error for', url, e);
    setGatewayReachability(false);
    return null;
  }
}


function updateAuthUIState(verified = null) {
  const token = getAdminToken();
  const dot = document.getElementById('header-auth-dot');
  const label = document.getElementById('header-auth-label');
  const authRequired = cachedStatus && cachedStatus.auth_required;

  if (token) {
    if (dot) {
      dot.style.background = '#3fb950';
      dot.style.boxShadow = '0 0 6px rgba(63, 185, 80, 0.6)';
    }
    if (label) label.innerText = 'Settings';
  } else if (authRequired) {
    if (dot) {
      dot.style.background = '#e3b341';
      dot.style.boxShadow = '0 0 6px rgba(227, 179, 65, 0.6)';
    }
    if (label) label.innerText = 'Auth Required';
  } else {
    if (dot) {
      dot.style.background = 'var(--text-muted)';
      dot.style.boxShadow = 'none';
    }
    if (label) label.innerText = 'Settings';
  }

  const modalInput = document.getElementById('admin-token-input');
  if (modalInput && document.activeElement !== modalInput) {
    modalInput.value = token;
  }

  const radioLocal = document.getElementById('storage-mode-local');
  const radioSession = document.getElementById('storage-mode-session');
  if (radioLocal && radioSession) {
    if (isTokenInLocalStorage() || !token) {
      radioLocal.checked = true;
    } else {
      radioSession.checked = true;
    }
  }

  const descEl = document.getElementById('settings-auth-status-desc');
  const pillEl = document.getElementById('settings-auth-pill');
  if (descEl && pillEl) {
    if (authRequired) {
      descEl.innerText = 'Appliance enforces authentication (SPECTRA_ADMIN_TOKEN active).';
      pillEl.className = 'pill pill-warning';
      pillEl.innerText = 'ENFORCED';
    } else {
      descEl.innerText = 'Appliance write operations open (no SPECTRA_ADMIN_TOKEN set).';
      pillEl.className = 'pill pill-success';
      pillEl.innerText = 'OPEN / DEV';
    }
  }

  const cfgTokenInput = document.getElementById('config-auth-token');
  if (cfgTokenInput && document.activeElement !== cfgTokenInput) {
    cfgTokenInput.value = token;
  }
}

function openAdminSettingsModal(isAuthPrompt = false) {
  const modal = document.getElementById('admin-settings-modal');
  if (!modal) return;
  modal.style.display = 'flex';

  const input = document.getElementById('admin-token-input');
  if (input) {
    input.value = getAdminToken();
    if (isAuthPrompt) {
      setTimeout(() => { input.focus(); input.select(); }, 50);
    }
  }

  const resultBox = document.getElementById('token-test-result');
  if (resultBox) resultBox.style.display = 'none';

  updateAuthUIState();
}

function closeAdminSettingsModal() {
  const modal = document.getElementById('admin-settings-modal');
  if (modal) modal.style.display = 'none';
}

function toggleAdminSettingsModal() {
  const modal = document.getElementById('admin-settings-modal');
  if (!modal) return;
  if (modal.style.display === 'flex') closeAdminSettingsModal();
  else openAdminSettingsModal();
}

function toggleTokenVisibility() {
  const input = document.getElementById('admin-token-input');
  const btn = document.getElementById('btn-toggle-token-vis');
  if (!input) return;
  if (input.type === 'password') {
    input.type = 'text';
    if (btn) btn.innerText = '🔒';
  } else {
    input.type = 'password';
    if (btn) btn.innerText = '👁️';
  }
}

function onAdminTokenInputChanged() {
  const resultBox = document.getElementById('token-test-result');
  if (resultBox) resultBox.style.display = 'none';
}

function onStorageModeChanged() {
  const token = document.getElementById('admin-token-input')?.value?.trim() || getAdminToken();
  const useLocal = document.getElementById('storage-mode-local')?.checked ?? true;
  if (token) {
    setAdminToken(token, useLocal);
  }
}

async function testAdminToken() {
  const input = document.getElementById('admin-token-input');
  const token = input ? input.value.trim() : '';
  const resultBox = document.getElementById('token-test-result');
  const btn = document.getElementById('btn-test-token');
  if (!resultBox) return;

  if (btn) { btn.disabled = true; btn.innerText = '⏳ Testing...'; }
  resultBox.style.display = 'block';

  try {
    const headers = {};
    if (token) {
      headers['Authorization'] = 'Bearer ' + token;
      headers['x-spectra-admin-token'] = token;
    }
    const res = await fetch('/admin/api/v1/auth/verify', {
      method: 'POST',
      headers
    });
    const data = await res.json();
    if (res.ok && data.authenticated) {
      resultBox.style.background = 'rgba(63, 185, 80, 0.15)';
      resultBox.style.border = '1px solid var(--success)';
      resultBox.style.color = '#3fb950';
      resultBox.innerHTML = `✅ <strong>Verified:</strong> ${escapeHtml(data.message || 'Token accepted by gateway')}`;
      const useLocal = document.getElementById('storage-mode-local')?.checked ?? true;
      setAdminToken(token, useLocal);
    } else {
      resultBox.style.background = 'rgba(248, 81, 73, 0.15)';
      resultBox.style.border = '1px solid var(--danger)';
      resultBox.style.color = '#f85149';
      resultBox.innerHTML = `❌ <strong>Rejected:</strong> ${escapeHtml(data.message || data.error || 'Token rejected (HTTP 401)')}`;
    }
  } catch (err) {
    resultBox.style.background = 'rgba(248, 81, 73, 0.15)';
    resultBox.style.border = '1px solid var(--danger)';
    resultBox.style.color = '#f85149';
    resultBox.innerHTML = `❌ <strong>Error:</strong> Failed to reach /admin/api/v1/auth/verify (${escapeHtml(err.message)})`;
  } finally {
    if (btn) { btn.disabled = false; btn.innerText = '🧪 Test'; }
  }
}

function saveAdminSettingsAndClose() {
  const input = document.getElementById('admin-token-input');
  const token = input ? input.value.trim() : '';
  const useLocal = document.getElementById('storage-mode-local')?.checked ?? true;
  setAdminToken(token, useLocal);
  showToast(token ? '🛡️ Admin token saved successfully' : 'ℹ️ Admin token cleared', 'success');
  closeAdminSettingsModal();
}

function clearAdminTokenAndNotify() {
  clearAdminToken();
  const input = document.getElementById('admin-token-input');
  if (input) input.value = '';
  const resultBox = document.getElementById('token-test-result');
  if (resultBox) resultBox.style.display = 'none';
  showToast('🗑️ Admin token removed from browser storage', 'info');
}

// =========================================================================
// Help & Keyboard Shortcuts Modal
// =========================================================================
function openHelpModal(tab) {
  const m = document.getElementById('help-modal');
  if (!m) return;
  m.style.display = 'flex';
  if (tab) switchHelpTab(tab);
}

function closeHelpModal() {
  const m = document.getElementById('help-modal');
  if (m) m.style.display = 'none';
}

function toggleHelpModal() {
  const m = document.getElementById('help-modal');
  if (!m) return;
  if (m.style.display === 'flex') closeHelpModal();
  else openHelpModal();
}

function switchHelpTab(tab) {
  const btnOverview = document.getElementById('help-tab-btn-overview');
  const btnShortcuts = document.getElementById('help-tab-btn-shortcuts');
  const paneOverview = document.getElementById('help-pane-overview');
  const paneShortcuts = document.getElementById('help-pane-shortcuts');
  if (tab === 'overview') {
    if (btnOverview) btnOverview.classList.add('active');
    if (btnShortcuts) btnShortcuts.classList.remove('active');
    if (paneOverview) paneOverview.style.display = 'flex';
    if (paneShortcuts) paneShortcuts.style.display = 'none';
  } else {
    if (btnOverview) btnOverview.classList.remove('active');
    if (btnShortcuts) btnShortcuts.classList.add('active');
    if (paneOverview) paneOverview.style.display = 'none';
    if (paneShortcuts) paneShortcuts.style.display = 'grid';
  }
}

// Compatibility aliases
function openShortcutsModal() { openHelpModal('shortcuts'); }
function closeShortcutsModal() { closeHelpModal(); }
function toggleShortcutsModal() { toggleHelpModal(); }

// =========================================================================
// Global Event Listeners & Shortcuts
// =========================================================================
window.addEventListener('keydown', (e) => {
  const activeEl = document.activeElement;
  const isInput = activeEl && (
    activeEl.tagName === 'INPUT' ||
    activeEl.tagName === 'TEXTAREA' ||
    activeEl.tagName === 'SELECT' ||
    activeEl.isContentEditable
  );

  if (e.key === 'Escape') {
    const mutationScheduleModal = document.getElementById('mutation-schedule-modal');
    const schedulesModal = document.getElementById('schedules-modal');
    const tokensModal = document.getElementById('tokens-modal');
    const adminSettingsModal = document.getElementById('admin-settings-modal');
    const configModal = document.getElementById('config-modal');
    const helpModal = document.getElementById('help-modal');
    const workerLogsModal = document.getElementById('worker-logs-modal');
    if (mutationScheduleModal && mutationScheduleModal.style.display === 'flex') {
      closeScheduleModal();
      return;
    }
    if (schedulesModal && schedulesModal.style.display === 'flex') {
      closeSchedulesModal();
      return;
    }
    if (tokensModal && tokensModal.style.display === 'flex') {
      closeTokensModal();
      return;
    }
    if (adminSettingsModal && adminSettingsModal.style.display === 'flex') {
      closeAdminSettingsModal();
      return;
    }
    if (configModal && configModal.style.display === 'flex') {
      closeConfigModal();
      return;
    }
    if (helpModal && helpModal.style.display === 'flex') {
      closeHelpModal();
      return;
    }
    if (workerLogsModal && workerLogsModal.style.display === 'flex') {
      closeWorkerLogsModal();
      return;
    }
    if (isInput) {
      if (activeEl.id === 'matrix-search-input' && activeEl.value) {
        activeEl.value = '';
        onMatrixSearch('');
      }
      activeEl.blur();
    }
    return;
  }

  if (isInput || e.metaKey || e.ctrlKey || e.altKey) return;

  if (e.key === '/' || e.key === 's') {
    e.preventDefault();
    const searchInput = document.getElementById('matrix-search-input');
    if (searchInput) {
      document.getElementById('section-matrix')?.scrollIntoView({ behavior: 'smooth' });
      searchInput.focus();
      searchInput.select();
    }
  } else if (e.key === '?') {
    e.preventDefault();
    toggleHelpModal();
  } else if (e.key === 'k') {
    e.preventDefault();
    window.open('/admin/security', '_blank', 'noopener,noreferrer');
  } else if (e.key === 'j') {
    e.preventDefault();
    toggleSchedulesModal();
  } else if (e.key === 'a') {
    e.preventDefault();
    toggleAdminSettingsModal();
  } else if (e.key === 'c') {
    e.preventDefault();
    toggleConfigModal();
  } else if (e.key === 'v') {
    e.preventDefault();
    toggleAsyncApiModal();
  } else if (e.key === 'r') {
    e.preventDefault();
    refreshAll();
  } else if (e.key === 'p' || e.key === ' ') {
    e.preventDefault();
    toggleAutoRefresh();
  } else if (e.key === 'C') {
    e.preventDefault();
    clearTraffic();
  } else if (e.key === 't') {
    e.preventDefault();
    document.getElementById('section-traffic')?.scrollIntoView({ behavior: 'smooth' });
  } else if (e.key === 'm') {
    e.preventDefault();
    document.getElementById('section-matrix')?.scrollIntoView({ behavior: 'smooth' });
  } else if (e.key === 'e') {
    e.preventDefault();
    document.getElementById('section-eventsink')?.scrollIntoView({ behavior: 'smooth' });
  }
});

window.addEventListener('beforeunload', (e) => {
  if (typeof isConfigDirty === 'function' && isConfigDirty()) {
    e.preventDefault();
    e.returnValue = '';
  }
});

async function refreshAll() {
  if (!autoRefreshActive) return;
  await Promise.all([
    typeof loadStatus === 'function' ? loadStatus() : Promise.resolve(),
    typeof loadEventSink === 'function' ? loadEventSink() : Promise.resolve(),
    typeof loadTraffic === 'function' ? loadTraffic() : Promise.resolve(),
    typeof loadRoutes === 'function' ? loadRoutes() : Promise.resolve(),
    typeof loadSchema === 'function' ? loadSchema() : Promise.resolve(),
    typeof loadIdemp === 'function' ? loadIdemp() : Promise.resolve(),
    typeof loadTokensList === 'function' ? loadTokensList() : Promise.resolve(),
    typeof loadSchedulesData === 'function' ? loadSchedulesData() : Promise.resolve(),
    typeof loadAsyncApiSpec === 'function' ? loadAsyncApiSpec() : Promise.resolve()
  ]);
}
