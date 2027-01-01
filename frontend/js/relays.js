// Relay grid: per-channel toggles, all-off, and inline rename.
const Relays = (() => {
  let gridEl, editing = false, latest = [];

  function init() {
    gridEl = document.getElementById('relay-grid');
    document.getElementById('btn-all-off').onclick = async () => {
      try { await API.allOff(); } catch (e) { App.toast(e.message, 'err'); }
    };
    document.getElementById('btn-edit-names').onclick = () => {
      if (editing) saveNames(); else { editing = true; render(latest); }
    };
  }

  async function toggle(ch, on) {
    try { await API.setRelay(ch, on); }
    catch (e) { App.toast(e.message, 'err'); }
  }

  async function saveNames() {
    const names = {};
    gridEl.querySelectorAll('input[data-ch]').forEach((inp) => {
      names[inp.dataset.ch] = inp.value.trim() || `Relay ${inp.dataset.ch}`;
    });
    try { await API.renameRelays(names); App.toast('Names saved', 'ok'); }
    catch (e) { App.toast(e.message, 'err'); }
    editing = false;
    render(latest);
  }

  function render(relays) {
    latest = relays || latest;
    document.getElementById('btn-edit-names').textContent = editing ? 'Save names' : 'Rename';
    gridEl.innerHTML = '';
    for (const r of latest) {
      const el = document.createElement('div');
      el.className = 'relay' + (r.on ? ' on' : '');
      const nameHtml = editing
        ? `<input data-ch="${r.channel}" value="${escapeAttr(r.name)}" />`
        : `<div class="rname"><span class="led"></span>${escapeHtml(r.name)}</div>`;
      el.innerHTML = `
        ${nameHtml}
        <div class="rmeta">IN${r.channel} · GPIO${r.pin}</div>
        <button class="toggle">${r.on ? 'ON' : 'OFF'}</button>`;
      el.querySelector('.toggle').onclick = () => toggle(r.channel, !r.on);
      gridEl.appendChild(el);
    }
  }

  return { init, render };
})();

function escapeHtml(s) { return String(s).replace(/[&<>]/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;' }[c])); }
function escapeAttr(s) { return String(s).replace(/"/g, '&quot;'); }
