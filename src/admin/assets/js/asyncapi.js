// =========================================================================
// SpectraGQL Admin - AsyncAPI 3.0 Contract Bridge
// =========================================================================

let cachedAsyncApiDoc = null;

function openAsyncApiModal(targetOp = null) {
  const url = targetOp ? `/admin/asyncapi#channel-${targetOp.toLowerCase()}` : '/admin/asyncapi';
  window.open(url, '_blank');
}

function toggleAsyncApiModal() {
  window.open('/admin/asyncapi', '_blank');
}

function openInAsyncApiStudio() {
  if (!cachedAsyncApiDoc) {
    if (typeof showToast === 'function') {
      showToast('No AsyncAPI contract available to export', 'error');
    }
    return;
  }

  const jsonStr = JSON.stringify(cachedAsyncApiDoc, null, 2);
  if (navigator.clipboard && navigator.clipboard.writeText) {
    navigator.clipboard.writeText(jsonStr).then(() => {
      if (typeof showToast === 'function') {
        showToast('AsyncAPI 3.0 contract copied to clipboard! Paste directly into AsyncAPI Studio.', 'success');
      }
    }).catch(() => {});
  }

  window.open('https://studio.asyncapi.com/', '_blank', 'noopener,noreferrer');
}

function downloadAsyncApiJson() {
  if (!cachedAsyncApiDoc) {
    if (typeof showToast === 'function') {
      showToast('No AsyncAPI contract loaded', 'error');
    }
    return;
  }

  const jsonStr = JSON.stringify(cachedAsyncApiDoc, null, 2);
  const blob = new Blob([jsonStr], { type: 'application/json' });
  const url = URL.createObjectURL(blob);
  const a = document.createElement('a');
  a.href = url;
  a.download = 'asyncapi.json';
  document.body.appendChild(a);
  a.click();
  document.body.removeChild(a);
  URL.revokeObjectURL(url);

  if (typeof showToast === 'function') {
    showToast('Downloaded asyncapi.json', 'success');
  }
}

async function loadAsyncApiSpec() {
  try {
    const resp = typeof adminFetch === 'function'
      ? await adminFetch('/admin/api/v1/asyncapi.json')
      : await fetch('/admin/api/v1/asyncapi.json');

    if (!resp.ok) return;

    const doc = await resp.json();
    cachedAsyncApiDoc = doc;

    const channelKeys = Object.keys(doc.channels || {});
    const badge = document.getElementById('header-asyncapi-badge');
    if (badge) {
      badge.innerText = channelKeys.length;
      badge.style.display = channelKeys.length > 0 ? 'inline-block' : 'none';
    }
  } catch (_) {
    // Non-critical background fetch failure
  }
}
