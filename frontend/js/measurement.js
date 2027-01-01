// PPK2 controls + live readouts.
const Measurement = (() => {
  let controlsEl, last = {};

  function init() {
    controlsEl = document.getElementById('ppk-controls');
  }

  function render(ppk) {
    last = ppk || last;
    const p = last;
    if (!controlsEl) return;

    if (!p.connected) {
      controlsEl.innerHTML = `<button class="btn primary small" id="ppk-connect">Connect PPK2</button>`;
      controlsEl.querySelector('#ppk-connect').onclick = guard(() => API.ppkConnect());
      setReadouts(null);
      return;
    }

    const isSource = p.mode === 'source';
    controlsEl.innerHTML = `
      <select id="ppk-mode" title="Measurement mode">
        <option value="source" ${isSource ? 'selected' : ''}>Source meter</option>
        <option value="ampere" ${!isSource ? 'selected' : ''}>Ampere meter</option>
      </select>
      <input id="ppk-volt" type="number" min="800" max="5000" step="100" value="${p.source_voltage_mv}"
             title="Source voltage (mV)" style="width:90px" ${isSource ? '' : 'disabled'} />
      <span class="muted" style="font-size:12px">mV</span>
      <button class="btn small ${p.dut_power ? 'on' : ''}" id="ppk-dut">DUT ${p.dut_power ? 'ON' : 'OFF'}</button>
      <button class="btn small ${p.measuring ? 'danger' : 'primary'}" id="ppk-meas">${p.measuring ? 'Stop' : 'Start'}</button>
      <button class="btn ghost small" id="ppk-disc">Disconnect</button>`;

    const mode = controlsEl.querySelector('#ppk-mode');
    const volt = controlsEl.querySelector('#ppk-volt');
    const applyConfig = guard(() => API.ppkConfig(mode.value, parseInt(volt.value, 10) || 5000));
    mode.onchange = applyConfig;
    volt.onchange = applyConfig;
    controlsEl.querySelector('#ppk-dut').onclick = guard(() => API.ppkDut(!p.dut_power));
    controlsEl.querySelector('#ppk-meas').onclick = guard(() => (p.measuring ? API.ppkStop() : API.ppkStart()));
    controlsEl.querySelector('#ppk-disc').onclick = guard(() => API.ppkDisconnect());

    setReadouts(p);
  }

  function setReadouts(p) {
    const c = document.getElementById('ro-current');
    const v = document.getElementById('ro-voltage');
    const w = document.getElementById('ro-power');
    if (!p || p.current_ua == null) { c.textContent = '—'; } else { c.textContent = RealtimeChart.fmt(p.current_ua); }
    v.textContent = p && p.voltage_mv != null ? (p.voltage_mv / 1000).toFixed(3) + ' V' : '—';
    w.textContent = p && p.power_mw != null ? p.power_mw.toFixed(3) + ' mW' : '—';
  }

  // Snappy current update straight from the live stream.
  function onSample(pt) {
    const c = document.getElementById('ro-current');
    if (c) c.textContent = RealtimeChart.fmt(pt.current_ua);
    if (last && last.voltage_mv != null) {
      const mw = (pt.current_ua / 1000) * (last.voltage_mv / 1000);
      const w = document.getElementById('ro-power');
      if (w) w.textContent = mw.toFixed(3) + ' mW';
    }
  }

  function guard(fn) {
    return async () => { try { await fn(); } catch (e) { App.toast(e.message, 'err'); } };
  }

  return { init, render, onSample };
})();
