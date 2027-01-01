// Orchestrator: charts, WebSocket, tab routing, recordings view.
const App = (() => {
  const charts = {};
  let ws = null, wsRetry = null;

  function toast(msg, kind = '') {
    const el = document.getElementById('toast');
    el.textContent = msg;
    el.className = 'toast ' + kind;
    clearTimeout(el._t);
    el._t = setTimeout(() => el.classList.add('hidden'), 3200);
  }

  function setView(name) {
    document.querySelectorAll('.tab').forEach(t => t.classList.toggle('active', t.dataset.view === name));
    document.querySelectorAll('.view').forEach(v => v.classList.toggle('active', v.id === 'view-' + name));
    if (name === 'data') loadRecordings();
  }

  // ---- WebSocket ----
  function connectWS() {
    const proto = location.protocol === 'https:' ? 'wss' : 'ws';
    ws = new WebSocket(`${proto}://${location.host}/ws`);
    ws.onopen = () => { pill('pill-ws', true, '● link'); };
    ws.onclose = () => { pill('pill-ws', false, '● link'); scheduleReconnect(); };
    ws.onerror = () => { try { ws.close(); } catch (e) {} };
    ws.onmessage = (ev) => handle(JSON.parse(ev.data));
  }
  function scheduleReconnect() {
    clearTimeout(wsRetry);
    wsRetry = setTimeout(connectWS, 1500);
  }

  function handle(msg) {
    if (msg.type === 'snapshot') {
      applyStatus(msg.status);
    } else if (msg.type === 'experiment') {
      Experiment.renderStatus(msg.status);
    } else if (msg.type === 'job') {
      Experiment.onJob(msg);
    } else if (msg.type === 'job_log' || msg.type === 'workload_output') {
      Experiment.onJobLog(msg);
    } else if (msg.type === 'startup_reconciliation') {
      Experiment.setStartupReconciliation(msg.evidence);
    } else if (msg.type === 'devices') {
      Devices.render(msg.devices);
      Experiment.setDevices(msg.devices);
    } else if (msg.type === 'serial') {
      Devices.onSerial(msg.device, msg.text);
      Experiment.onExternalOutput(`uart:${msg.device}`, msg.text);
    } else if (msg.type === 'flash') {
      Devices.onFlash(msg.device, msg.text);
      Experiment.onExternalOutput(`flash:${msg.device}`, msg.text);
    } else if (msg.type === 'sample') {
      charts.control.push(msg);
      charts.exp.push(msg);
      Measurement.onSample(msg);
    }
  }

  function applyStatus(s) {
    if (s.relays) { Relays.render(s.relays); Experiment.setRelays(s.relays); }
    if (s.ppk2) {
      Measurement.render(s.ppk2);
      Experiment.setBenchStatus({ ppk2: s.ppk2 });
      pill('pill-ppk', s.ppk2.connected, '● PPK2');
      document.getElementById('pill-sim').classList.toggle('hidden', !s.ppk2.simulated);
    }
    if (s.devices) { Devices.render(s.devices); Experiment.setDevices(s.devices); }
    if (s.startup_reconciliation) Experiment.setStartupReconciliation(s.startup_reconciliation);
    if (s.experiment) Experiment.renderStatus(s.experiment);
    if (s.jobs) Experiment.setJobs(s.jobs);
  }

  function pill(id, ok, label) {
    const el = document.getElementById(id);
    el.textContent = label;
    el.classList.toggle('good', ok);
    el.classList.toggle('bad', !ok);
  }

  // ---- Recordings ----
  async function loadRecordings() {
    const host = document.getElementById('recordings');
    host.innerHTML = '<p class="muted">Loading…</p>';
    let rows;
    try { rows = await API.recordings(); } catch (e) { host.innerHTML = `<p class="muted">${e.message}</p>`; return; }
    if (!rows.length) { host.innerHTML = '<p class="muted">No recordings yet. Run an experiment to create one.</p>'; return; }
    host.innerHTML = `
      <table><thead><tr>
        <th>Name</th><th>Started</th><th>Duration</th><th>Rows</th><th>Size</th><th>Workload</th><th>State</th><th></th>
      </tr></thead><tbody>
      ${rows.map(r => `
        <tr>
          <td><b>${esc(r.name)}</b><br><span class="muted">${esc(r.run_id)}</span></td>
          <td>${esc(r.started_at)}</td>
          <td>${(r.duration_s||0).toFixed(1)}s</td>
          <td>${r.samples}</td>
          <td>${fmtBytes(r.size_bytes)}</td>
          <td>${r.workload_project ? `<span class="badge ${esc(r.workload_status || 'idle')}">${esc(r.workload_project)} ${esc(r.workload_status || '')}</span>` : '<span class="muted">—</span>'}</td>
          <td><span class="badge ${r.state}">${esc(r.state||'')}</span></td>
          <td class="row gap">
            <a class="btn small primary" href="${API.downloadUrl(r.csv_file)}" download>CSV</a>
            <button class="btn small ghost" data-meta="${esc(r.meta_file)}">Info</button>
            <button class="btn small danger" data-del="${esc(r.run_id)}">Del</button>
          </td>
        </tr>`).join('')}
      </tbody></table>`;
    host.querySelectorAll('[data-del]').forEach(b => b.onclick = async () => {
      if (!confirm('Delete recording ' + b.dataset.del + '?')) return;
      try { await API.deleteRecording(b.dataset.del); loadRecordings(); } catch (e) { toast(e.message, 'err'); }
    });
    host.querySelectorAll('[data-meta]').forEach(b => b.onclick = async () => {
      try {
        setView('experiment');
        await Experiment.showRecordingMeta(b.dataset.meta);
      }
      catch (e) { toast(e.message, 'err'); }
    });
  }

  function fmtBytes(n) {
    if (n < 1024) return n + ' B';
    if (n < 1048576) return (n / 1024).toFixed(1) + ' KB';
    return (n / 1048576).toFixed(2) + ' MB';
  }

  // ---- boot ----
  function init() {
    charts.control = new RealtimeChart(document.getElementById('chart-control'), { windowS: 30 });
    charts.exp = new RealtimeChart(document.getElementById('chart-exp'), { windowS: 60 });
    charts.control.start();
    charts.exp.start();

    Relays.init();
    Measurement.init();
    Devices.init();
    Experiment.init();

    document.querySelectorAll('.tab').forEach(t => t.onclick = () => setView(t.dataset.view));
    document.getElementById('btn-refresh-data').onclick = loadRecordings;

    connectWS();
    // initial REST fetch in case WS snapshot is delayed
    API.status().then(applyStatus).catch(() => {});
  }

  return { init, toast, charts, setView };
})();

window.addEventListener('DOMContentLoaded', App.init);
