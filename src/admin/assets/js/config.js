// =========================================================================
// SpectraGQL Admin - In-App TOML Configuration Editor
// =========================================================================

let originalConfigContent = null;
let isConfigMaximized = false;

function isConfigDirty() {
  const textarea = document.getElementById('config-editor-textarea');
  if (!textarea || originalConfigContent === null) return false;
  return textarea.value !== originalConfigContent;
}

function toggleConfigMaximize() {
  const d = document.getElementById('config-modal-dialog');
  const btn = document.getElementById('config-maximize-btn');
  if (!d) return;
  isConfigMaximized = !isConfigMaximized;
  if (isConfigMaximized) {
    d.style.width = '100vw';
    d.style.height = '100vh';
    d.style.maxWidth = '100vw';
    d.style.maxHeight = '100vh';
    d.style.borderRadius = '0';
    d.style.border = 'none';
    if (btn) {
      btn.innerText = '🗗';
      btn.title = 'Restore Window Size';
    }
  } else {
    d.style.width = '96vw';
    d.style.height = '92vh';
    d.style.maxWidth = '1400px';
    d.style.maxHeight = '94vh';
    d.style.borderRadius = '10px';
    d.style.border = '1px solid #30363d';
    if (btn) {
      btn.innerText = '⛶';
      btn.title = 'Maximize Window';
    }
  }
}

async function loadConfigData() {
  const banner = document.getElementById('config-alert-banner');
  if (banner) banner.style.display = 'none';
  const data = await fetchJSON('/admin/api/v1/config');
  if (!data) return;

  const badge = document.getElementById('config-backend-badge');
  if (badge) {
    badge.innerText = data.backend.toUpperCase();
    if (data.backend === 'postgres') {
      badge.className = 'pill pill-strangled';
    } else if (data.backend === 'redis') {
      badge.className = 'pill pill-danger';
    } else if (data.backend === 'file') {
      badge.className = 'pill pill-mode-b';
    } else {
      badge.className = 'pill pill-monolith';
    }
  }

  const descEl = document.getElementById('config-descriptor');
  if (descEl) descEl.innerText = data.descriptor;

  const verEl = document.getElementById('config-version');
  if (verEl) verEl.innerText = '#' + data.version;

  const hashEl = document.getElementById('config-hash');
  if (hashEl) hashEl.innerText = data.hash ? data.hash.substring(0, 12) + '...' : '--';

  const textarea = document.getElementById('config-editor-textarea');
  if (textarea) {
    textarea.value = data.content;
    originalConfigContent = data.content;
  }
}

function initEditorKeybindings() {
  const textarea = document.getElementById('config-editor-textarea');
  if (!textarea || textarea.dataset.shortcutsBound) return;
  textarea.dataset.shortcutsBound = 'true';

  textarea.addEventListener('keydown', (e) => {
    // 1. Toggle Comment: Cmd+/ (Mac) or Ctrl+/ (Win/Linux)
    if ((e.metaKey || e.ctrlKey) && (e.key === '/' || e.code === 'Slash')) {
      e.preventDefault();
      const val = textarea.value;
      const selStart = textarea.selectionStart;
      const selEnd = textarea.selectionEnd;

      // Find start of first selected line
      const lineStart = val.lastIndexOf('\n', selStart - 1) + 1;

      // Find end of last selected line
      let lineEnd = val.indexOf('\n', selEnd);
      if (lineEnd === -1) lineEnd = val.length;
      if (selEnd > selStart && val[selEnd - 1] === '\n') {
        lineEnd = selEnd - 1;
      }

      const selectedBlock = val.substring(lineStart, lineEnd);
      const lines = selectedBlock.split('\n');

      // Check if all non-empty lines are commented
      const nonEmpties = lines.filter(l => l.trim().length > 0);
      const allCommented = nonEmpties.length > 0 && nonEmpties.every(l => /^\s*#/.test(l));

      let transformed;
      if (allCommented) {
        // Uncomment: strip leading '#' and optional single space
        transformed = lines.map(l => l.replace(/^(\s*)#\s?/, '$1'));
      } else {
        // Comment: prepend '# ' (preserving empty lines in multiline)
        transformed = lines.map(l => {
          if (l.trim().length === 0 && lines.length > 1) return l;
          return l.replace(/^(\s*)(.*)$/, '$1# $2');
        });
      }

      const newBlock = transformed.join('\n');
      textarea.setRangeText(newBlock, lineStart, lineEnd, 'select');
      textarea.dispatchEvent(new Event('input', { bubbles: true }));
      return;
    }

    // 2. Tab / Shift+Tab Indentation
    if (e.key === 'Tab') {
      e.preventDefault();
      const val = textarea.value;
      const selStart = textarea.selectionStart;
      const selEnd = textarea.selectionEnd;

      if (!e.shiftKey && selStart === selEnd) {
        textarea.setRangeText('  ', selStart, selEnd, 'end');
        textarea.dispatchEvent(new Event('input', { bubbles: true }));
      } else {
        const lineStart = val.lastIndexOf('\n', selStart - 1) + 1;
        let lineEnd = val.indexOf('\n', selEnd);
        if (lineEnd === -1) lineEnd = val.length;
        if (selEnd > selStart && val[selEnd - 1] === '\n') {
          lineEnd = selEnd - 1;
        }

        const lines = val.substring(lineStart, lineEnd).split('\n');
        const transformed = e.shiftKey
          ? lines.map(l => l.replace(/^ {1,2}/, ''))
          : lines.map(l => '  ' + l);

        const newBlock = transformed.join('\n');
        textarea.setRangeText(newBlock, lineStart, lineEnd, 'select');
        textarea.dispatchEvent(new Event('input', { bubbles: true }));
      }
    }
  });
}

function openConfigModal() {
  const m = document.getElementById('config-modal');
  if (!m) return;
  initEditorKeybindings();
  const tokenInput = document.getElementById('config-auth-token');
  if (tokenInput) {
    tokenInput.value = getAdminToken();
  }
  m.style.display = 'flex';
  loadConfigData();
}

function closeConfigModal(force = false) {
  if (!force && isConfigDirty()) {
    if (!confirm('You have unsaved changes in the configuration editor.\n\nAre you sure you want to close and discard your changes?')) {
      return false;
    }
  }
  const m = document.getElementById('config-modal');
  if (m) m.style.display = 'none';
  return true;
}

function toggleConfigModal() {
  const m = document.getElementById('config-modal');
  if (!m) return;
  if (m.style.display === 'flex') closeConfigModal();
  else openConfigModal();
}

function showConfigBanner(isSuccess, message, details = '') {
  const banner = document.getElementById('config-alert-banner');
  if (!banner) return;
  banner.style.display = 'block';
  if (isSuccess) {
    banner.style.background = 'rgba(63, 185, 80, 0.15)';
    banner.style.borderColor = 'var(--success)';
    banner.style.color = '#3fb950';
  } else {
    banner.style.background = 'rgba(248, 81, 73, 0.15)';
    banner.style.borderColor = 'var(--danger)';
    banner.style.color = '#f85149';
  }
  banner.innerHTML = `<div><strong>${isSuccess ? '✅ Success' : '❌ Validation Error'}:</strong> ${escapeHtml(message)}</div>` +
    (details ? `<div style="margin-top: 4px; font-size: 11.5px; opacity: 0.9;">${details}</div>` : '');
}

async function validateConfigCandidate() {
  const textarea = document.getElementById('config-editor-textarea');
  if (!textarea) return;
  const content = textarea.value;
  try {
    const res = await fetch('/admin/api/v1/config/validate', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ content })
    });
    const data = await res.json();
    if (data.valid) {
      let summaryDetails = '';
      if (data.summary) {
        summaryDetails = `Apps: ${data.summary.apps_count} | Routes: ${data.summary.routes_count} | Upstreams: ${data.summary.named_upstreams_count} | Interceptors: ${data.summary.interceptors_count} | Dispatch: ${data.summary.broker_method} (${data.summary.broker_addr})`;
      }
      if (data.warnings && data.warnings.length > 0) {
        summaryDetails += `<br><span style="color: var(--warning);">⚠️ ${escapeHtml(data.warnings.join(', '))}</span>`;
      }
      showConfigBanner(true, 'Configuration syntax & upstreams validated successfully.', summaryDetails);
    } else {
      showConfigBanner(false, 'Configuration failed validation.', data.errors ? data.errors.join('<br>') : 'Syntax error');
    }
  } catch (e) {
    showConfigBanner(false, 'Validation request failed: ' + e.message);
  }
}

async function saveAndHotReloadConfig() {
  const textarea = document.getElementById('config-editor-textarea');
  if (!textarea) return;
  const content = textarea.value;
  const token = document.getElementById('config-auth-token')?.value?.trim();
  if (token && token !== getAdminToken()) {
    setAdminToken(token, isTokenInLocalStorage());
  }

  const headers = getAuthHeaders({ 'Content-Type': 'application/json' });

  try {
    const res = await adminFetch('/admin/api/v1/config', {
      method: 'POST',
      headers,
      body: JSON.stringify({ content, reload: true })
    });
    const data = await res.json();
    if (res.ok && data.success) {
      showConfigBanner(true, `Revision #${data.version} saved and hot-reloaded into gateway runtime!`, `SHA: ${data.hash}`);
      const verEl = document.getElementById('config-version');
      if (verEl) verEl.innerText = '#' + data.version;
      const hashEl = document.getElementById('config-hash');
      if (hashEl) hashEl.innerText = data.hash ? data.hash.substring(0, 12) + '...' : '--';
      originalConfigContent = content;
      if (typeof loadStatus === 'function') loadStatus();
      if (typeof loadRoutes === 'function') loadRoutes();
      if (typeof loadSchema === 'function') loadSchema();
    } else {
      showConfigBanner(false, data.message || data.error || 'Failed to save configuration');
    }
  } catch (e) {
    showConfigBanner(false, 'Save request failed: ' + e.message);
  }
}

async function reloadConfigFromStore() {
  const token = document.getElementById('config-auth-token')?.value?.trim();
  if (token && token !== getAdminToken()) {
    setAdminToken(token, isTokenInLocalStorage());
  }
  try {
    const res = await adminFetch('/admin/api/v1/config/reload', {
      method: 'POST',
      headers: getAuthHeaders()
    });
    const data = await res.json();
    if (res.ok && data.success) {
      showConfigBanner(true, `Hot-reloaded revision #${data.version} from persistent store!`, `SHA: ${data.hash}`);
      loadConfigData();
      if (typeof loadStatus === 'function') loadStatus();
      if (typeof loadRoutes === 'function') loadRoutes();
      if (typeof loadSchema === 'function') loadSchema();
    } else {
      showConfigBanner(false, data.message || data.error || 'Reload failed');
    }
  } catch (e) {
    showConfigBanner(false, 'Reload request failed: ' + e.message);
  }
}

function copyConfigToClipboard() {
  const textarea = document.getElementById('config-editor-textarea');
  if (!textarea) return;
  navigator.clipboard.writeText(textarea.value).then(() => {
    showConfigBanner(true, 'Configuration copied to clipboard.');
  }).catch(err => {
    showConfigBanner(false, 'Failed to copy to clipboard: ' + err.message);
  });
}
