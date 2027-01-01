// Devices tab: per-board power/boot/console/flash + UART terminal.
const Devices = (() => {
  let gridEl, termEl, titleEl, inputEl, sendBtn;
  let devices = [], ports = [], firmware = [];
  const buffers = {};            // device_id -> accumulated text
  let active = null;             // device_id whose stream is shown in the terminal
  const MAX_BUF = 200000;

  function init() {
    gridEl = document.getElementById('device-grid');
    termEl = document.getElementById('term');
    titleEl = document.getElementById('term-title');
    inputEl = document.getElementById('term-input');
    sendBtn = document.getElementById('term-send');

    document.getElementById('fw-upload').onclick = uploadFirmware;
    document.getElementById('fw-refresh').onclick = refreshPorts;
    document.getElementById('auto-map').onclick = async () => {
      if (!confirm('Auto-map will power each board ON one at a time (cold reset) and watch which CH348 port responds. Continue?')) return;
      setActive('automap');
      try { await API.automap(); App.toast('Auto-mapping… watch the console', 'ok'); }
      catch (e) { App.toast(e.message, 'err'); }
    };
    document.getElementById('detect-baud').onclick = async () => {
      if (!confirm('Detect baud will power-cycle each mapped board several times to find its console baud. Continue?')) return;
      setActive('automap');
      try { await API.detectBaud(); App.toast('Detecting baud… watch the console', 'ok'); }
      catch (e) { App.toast(e.message, 'err'); }
    };
    document.getElementById('show-report').onclick = async () => {
      try {
        const r = await API.deviceReport();
        setActive('automap');
        buffers['automap'] = r.text + '\n';
        termEl.textContent = buffers['automap'];
        titleEl.textContent = r.file || 'report';
      } catch (e) { App.toast(e.message, 'err'); }
    };
    document.getElementById('term-clear').onclick = () => { if (active) { buffers[active] = ''; termEl.textContent = ''; } };
    sendBtn.onclick = sendInput;
    inputEl.addEventListener('keydown', e => { if (e.key === 'Enter') sendInput(); });

    refreshPorts();
    refreshFirmware();
  }

  async function refreshPorts() {
    try { ports = await API.serialPorts(); } catch (e) { ports = []; }
    render(devices);
  }
  async function refreshFirmware() {
    try { firmware = await API.firmware(); } catch (e) { firmware = []; }
    renderFirmware();
    render(devices);
  }

  function renderFirmware() {
    const host = document.getElementById('firmware-list');
    if (!firmware.length) { host.innerHTML = '<span class="muted">No firmware uploaded.</span>'; return; }
    host.innerHTML = firmware.map(f =>
      `<span class="fw-chip">${esc(f.file)} <small>(${fmtBytes(f.size_bytes)})</small>
       <a data-delfw="${esc(f.file)}" title="delete">✕</a></span>`).join(' ');
    host.querySelectorAll('[data-delfw]').forEach(a => a.onclick = async () => {
      try { await API.deleteFirmware(a.dataset.delfw); refreshFirmware(); } catch (e) { App.toast(e.message, 'err'); }
    });
  }

  async function uploadFirmware() {
    const inp = document.getElementById('fw-file');
    if (!inp.files.length) { App.toast('Choose a .bin file first', 'err'); return; }
    try { await API.uploadFirmware(inp.files[0]); inp.value = ''; refreshFirmware(); App.toast('Firmware uploaded', 'ok'); }
    catch (e) { App.toast(e.message, 'err'); }
  }

  function render(list) {
    devices = list || devices;
    if (!gridEl) return;
    gridEl.innerHTML = '';
    for (const d of devices) gridEl.appendChild(card(d));
  }

  function card(d) {
    const el = document.createElement('div');
    el.className = 'card device';
    const owner = d.serial_owner || null;
    const ownerName = owner ? owner.owner : null;
    const ownerDetail = owner && owner.detail ? `: ${owner.detail}` : '';
    const serialBusy = !!(ownerName && ownerName !== 'console');
    const serialState = ownerName ? `${ownerName}${ownerDetail}` : (d.console_open ? 'console' : 'free');
    const externalLock = !!(owner && owner.cross_process && owner.lock_id);
    const busyAttr = serialBusy ? 'disabled' : '';
    const busyTitle = serialBusy ? ` title="serial owned by ${esc(serialState)}"` : '';
    const portOpts = ['<option value="">— unassigned —</option>']
      .concat(ports.map(p => `<option value="${esc(p.device)}" ${d.serial_port === p.device ? 'selected' : ''}>${esc(p.device)} (${esc(p.description)})</option>`));
    // keep a currently-assigned port visible even if not in the live list
    if (d.serial_port && !ports.some(p => p.device === d.serial_port))
      portOpts.push(`<option value="${esc(d.serial_port)}" selected>${esc(d.serial_port)} (saved)</option>`);
    const fwOpts = ['<option value="">firmware…</option>']
      .concat(firmware.map(f => `<option value="${esc(f.file)}">${esc(f.file)}</option>`));

    el.innerHTML = `
      <div class="card-head">
        <h2>${esc(d.name)} <span class="muted" style="font-weight:400">${esc(d.chip)}</span></h2>
        <div class="row gap leds">
          <span class="led-dot ${d.powered ? 'on' : ''}" title="power">PWR</span>
          <span class="led-dot ${d.boot_high ? '' : 'boot'}" title="boot ${d.boot_high ? 'run' : 'download'}">BOOT</span>
          <span class="led-dot ${d.console_open ? 'con' : ''}" title="console">UART</span>
          ${d.flashing ? '<span class="led-dot flash" title="flashing">FLASH</span>' : ''}
          ${serialBusy ? `<span class="led-dot busy" title="serial ${esc(serialState)}">BUSY</span>` : ''}
        </div>
      </div>
      <div class="dev-meta">power ch${d.power_channel} · boot GPIO${d.boot_gpio} · ttl ch${d.ttl_channel} · serial ${esc(serialState)} · console ${d.baud} · runner ${d.runner_baud || '—'} · flash ${d.flash_baud}</div>
      ${externalLock ? `<div class="evidence-detail"><span class="partial" title="${esc(owner.lock_file || '')}">external serial lock pid ${esc(owner.pid || '-')} · ${esc(owner.lock_id)}</span><button class="btn ghost small" data-act="release-lock">Release lock</button></div>` : ''}
      <div class="row gap" style="margin:8px 0">
        <select data-act="port" style="flex:1" ${busyAttr}${busyTitle}>${portOpts.join('')}</select>
      </div>
      <div class="row gap" style="flex-wrap:wrap">
        <button class="btn small ${d.powered ? 'on' : ''}" data-act="power" ${busyAttr}${busyTitle}>${d.powered ? 'Power OFF' : 'Power ON'}</button>
        <button class="btn small" data-act="reset" ${busyAttr}${busyTitle}>Reset</button>
        <button class="btn small" data-act="boot" ${busyAttr}${busyTitle}>Bootloader</button>
        <button class="btn small ${d.console_open ? 'danger' : 'primary'}" data-act="console" ${busyAttr}${busyTitle}>${d.console_open ? 'Close UART' : 'Open UART'}</button>
      </div>
      <div class="row gap flash-row" style="margin-top:8px">
        <select data-act="fw" style="flex:1" ${busyAttr}${busyTitle}>${fwOpts.join('')}</select>
        <input data-act="addr" value="0x0" style="width:80px" title="flash address" ${busyAttr} />
        <button class="btn small" data-act="flash" ${(d.flashing || serialBusy) ? 'disabled' : ''}${busyTitle}>${d.flashing ? 'Flashing…' : 'Flash'}</button>
      </div>`;

    const g = sel => el.querySelector(sel);
    g('[data-act="port"]').onchange = e => guard(() => API.assignPort(d.id, e.target.value || null))();
    g('[data-act="power"]').onclick = guard(() => API.devicePower(d.id, !d.powered));
    g('[data-act="reset"]').onclick = guard(() => API.deviceReset(d.id));
    g('[data-act="boot"]').onclick = guard(async () => { setActive(d.id); await API.deviceBootloader(d.id); });
    g('[data-act="console"]').onclick = guard(async () => {
      if (d.console_open) { await API.consoleClose(d.id); }
      else { await API.consoleOpen(d.id, null); setActive(d.id); }
    });
    if (externalLock) {
      g('[data-act="release-lock"]').onclick = guard(async () => {
        const forceLive = !!owner.pid;
        if (forceLive && !confirm(`Release live external serial lock for ${d.name}? Only do this after confirming PID ${owner.pid} is not using the port.`)) return;
        await API.releaseSerialLock(owner.lock_id, forceLive, `dashboard release for ${d.id}`);
        App.toast('Serial lock released', 'ok');
        refreshPorts();
        try { Devices.render(await API.devices()); } catch (e) {}
      });
    }
    g('[data-act="flash"]').onclick = guard(async () => {
      const file = g('[data-act="fw"]').value;
      const addr = g('[data-act="addr"]').value.trim() || '0x0';
      if (!file) { App.toast('Select firmware', 'err'); return; }
      if (!d.serial_port) { App.toast('Assign a serial port first', 'err'); return; }
      setActive(d.id);
      append(d.id, `\n=== Flashing ${d.name} (${d.chip}) ${file} @ ${addr} ===\n`);
      await API.flash(d.id, [{ address: addr, file }], null);
    });
    return el;
  }

  // ---- terminal ----
  function setActive(id) {
    active = id;
    const d = devices.find(x => x.id === id);
    titleEl.textContent = d ? d.name : id;
    termEl.textContent = buffers[id] || '';
    updateInput();
    termEl.scrollTop = termEl.scrollHeight;
  }
  function updateInput() {
    const d = devices.find(x => x.id === active);
    const owner = d && d.serial_owner ? d.serial_owner.owner : null;
    const enabled = !!(d && d.console_open && (!owner || owner === 'console'));
    inputEl.disabled = !enabled; sendBtn.disabled = !enabled;
    inputEl.placeholder = enabled ? 'type and press Enter to send to UART…' : 'open the UART console to send input';
  }
  async function sendInput() {
    if (!active || !inputEl.value) return;
    try { await API.consoleWrite(active, inputEl.value, true); inputEl.value = ''; }
    catch (e) { App.toast(e.message, 'err'); }
  }

  function append(id, text) {
    buffers[id] = ((buffers[id] || '') + text).slice(-MAX_BUF);
    if (id === active) {
      const atBottom = termEl.scrollTop + termEl.clientHeight >= termEl.scrollHeight - 30;
      termEl.textContent = buffers[id];
      if (atBottom) termEl.scrollTop = termEl.scrollHeight;
    }
  }

  // ---- WS hooks ----
  function onSerial(id, text) { append(id, text); }
  function onFlash(id, text) { if (!active) setActive(id); append(id, text); }
  function onStatus(list) { render(list); updateInput(); }

  return { init, render: onStatus, onSerial, onFlash, refreshPorts };

  function guard(fn) { return async () => { try { await fn(); } catch (e) { App.toast(e.message, 'err'); } }; }
  function fmtBytes(n) { return n < 1024 ? n + ' B' : n < 1048576 ? (n / 1024).toFixed(1) + ' KB' : (n / 1048576).toFixed(2) + ' MB'; }
})();
