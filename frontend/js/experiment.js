// Experiment cockpit: job submission, live output, and result matrices.
const Experiment = (() => {
  const LS_KEY = 'prm_experiment_cockpit';
  const MODEL_OPTIONS = ['TM_BO', 'TM_VANILLA', 'TM_SPARSE'];
  const DATASET_OPTIONS = ['UKMNCT_IIoT_FDIA', 'IoT_clean'];
  const TRANSPORT_OPTIONS = ['bitpack', 'raw'];
  const MATRIX_VIEW_IDS = ['overview', 'accuracy', 'speed', 'power', 'transport', 'resources', 'environment', 'raw'];
  const WORKFLOW_PRESETS = [
    { id: 'preflight', title: 'Preflight Only' },
    { id: 'smoke', title: 'Smoke Sanity' },
    { id: 'pilot', title: 'Pilot Matrix' },
    { id: 'paired', title: 'Paired Host/Raw' },
    { id: 'gold_raw', title: 'Gold Raw On-Device' },
    { id: 'resume', title: 'Resume Remaining' },
  ];

  let formEl, statusEl, termEl, resultsEl, pauseBtnEl, logStreamEl, logSearchEl;
  let steps = [], relayMeta = [], devicesList = [], jobs = [];
  let pipelineComparisonSummary = null;
  let activeJobId = null, activeRunMcu = 'python', terminalPaused = false, lastMetaFile = null;
  let selectedJobId = null;
  let selectedLogStream = 'workload';
  let terminalRawText = '';
  let logStreamMeta = {};
  let submitting = false;
  let logCatchupTimer = null, logCatchupInFlight = false;
  let schemaContracts = null, lastStatus = { state: 'idle' };
  let startupReconciliation = null;
  let benchStatus = { ppk2: null };
  const logOffsets = {};
  const ACTIVE_JOB_STATUSES = new Set(['submitted', 'starting', 'running', 'stopping']);

  function defaults() {
    return {
      kind: 'esp32_paper',
      profile: 'pilot',
      name: 'esp32-paper-pilot',
      notes: '',
      device: '',
      data_pipeline: 'host_preprocessed',
      online_preproc: 'standardize',
      twine_bits: 1,
      thermometer_bits: 6,
      build: false,
      flash: false,
      smoke: true,
      serial_adapter_benchmark: false,
      study: true,
      models: MODEL_OPTIONS.slice(),
      datasets: DATASET_OPTIONS.slice(),
      transports: ['bitpack'],
      runs: 3,
      epochs: null,
      tree_epochs: 1,
      nn_epochs: 20,
      train_samples: 96,
      test_samples: 48,
      seed: 42,
      safe_checksum: true,
      mcu_transport: 'python',
      dry_run: false,
      log_rate_hz: 1000,
      voltage: 3300,
      dut_power: true,
      all_off: true,
      advanced: false,
    };
  }

  function init() {
    formEl = document.getElementById('exp-form');
    statusEl = document.getElementById('exp-status');
    termEl = document.getElementById('exp-terminal');
    logStreamEl = document.getElementById('exp-log-stream');
    logSearchEl = document.getElementById('exp-log-search');
    resultsEl = document.getElementById('exp-results');
    pauseBtnEl = document.getElementById('exp-term-pause');
    document.getElementById('btn-exp-run').onclick = run;
    document.getElementById('btn-exp-stop').onclick = stop;
    document.getElementById('btn-exp-refresh-jobs').onclick = loadJobs;
    pauseBtnEl.onclick = () => {
      terminalPaused = !terminalPaused;
      pauseBtnEl.textContent = terminalPaused ? 'Resume' : 'Pause';
      pauseBtnEl.classList.toggle('on', terminalPaused);
      if (!terminalPaused) termEl.scrollTop = termEl.scrollHeight;
    };
    if (logStreamEl) {
      logStreamEl.onchange = () => {
        selectedLogStream = logStreamEl.value || 'workload';
        if (selectedJobId) loadSelectedJobLog(selectedJobId, selectedLogStream, true);
      };
    }
    if (logSearchEl) logSearchEl.oninput = () => renderTerminalText();
    document.getElementById('exp-term-download').onclick = downloadSelectedLog;
    document.getElementById('exp-term-clear').onclick = () => {
      terminalRawText = '';
      renderTerminalText();
    };
    load();
    renderForm();
    loadJobs();
    loadSchemaContracts();
    startLogCatchupPolling();
  }

  async function loadSchemaContracts() {
    try {
      const response = await API.experimentSchemas();
      schemaContracts = schemasById(response?.schemas || []);
    } catch (e) {
      schemaContracts = { _error: e.message || String(e) };
    }
    renderStatus(lastStatus);
  }

  function schemasById(items) {
    return items.reduce((acc, item) => {
      if (item?.id) acc[item.id] = item;
      return acc;
    }, {});
  }

  function load() {
    try {
      const saved = JSON.parse(localStorage.getItem(LS_KEY));
      if (saved?.meta) window._expMeta = { ...defaults(), ...saved.meta };
      if (Array.isArray(saved?.steps)) steps = saved.steps;
    } catch (e) {}
    if (!window._expMeta) window._expMeta = defaults();
  }

  function persist() {
    localStorage.setItem(LS_KEY, JSON.stringify({ meta: collectMeta(), steps }));
  }

  function setRelays(relays) {
    if (relayMeta.length) return;
    relayMeta = (relays || []).map(r => ({ channel: r.channel, name: r.name }));
    if (!steps.length) steps = [defaultStep()];
    renderForm();
  }

  function setDevices(list) {
    devicesList = list || [];
    renderForm();
  }

  function setBenchStatus(status) {
    benchStatus = { ...benchStatus, ...(status || {}) };
    renderForm();
    renderStatus(lastStatus);
  }

  function setJobs(list) {
    jobs = Array.isArray(list) ? list : [];
    renderResultsShell();
  }

  function setStartupReconciliation(evidence) {
    startupReconciliation = evidence || null;
    renderStatus(lastStatus);
  }

  function defaultStep() {
    const relays = {};
    for (const r of relayMeta) relays[r.channel] = false;
    return { label: 'idle', duration_s: 5, relays };
  }

  function applyProfile(meta, profile) {
    const m = { ...meta, profile };
    if (profile === 'preflight') {
      Object.assign(m, {
        name: 'esp32-paper-preflight',
        build: false,
        flash: false,
        smoke: false,
        serial_adapter_benchmark: false,
        study: false,
        dry_run: true,
        runs: 1,
        train_samples: 32,
        test_samples: 16,
      });
    } else if (profile === 'smoke') {
      Object.assign(m, {
        name: 'esp32-paper-smoke',
        build: false,
        flash: false,
        smoke: true,
        serial_adapter_benchmark: false,
        study: false,
        models: ['TM_BO'],
        datasets: ['UKMNCT_IIoT_FDIA'],
        transports: ['bitpack'],
        runs: 1,
        epochs: 1,
        train_samples: 32,
        test_samples: 16,
      });
    } else if (profile === 'pilot') {
      Object.assign(m, {
        name: 'esp32-paper-pilot',
        smoke: true,
        serial_adapter_benchmark: false,
        study: true,
        models: MODEL_OPTIONS.slice(),
        datasets: DATASET_OPTIONS.slice(),
        transports: ['bitpack'],
        runs: 3,
        epochs: null,
        train_samples: 96,
        test_samples: 48,
      });
    } else if (profile === 'paired') {
      Object.assign(m, {
        name: 'esp32-paper-paired-raw-leg',
        smoke: true,
        serial_adapter_benchmark: true,
        study: true,
        data_pipeline: 'onchip_online_preproc',
        online_preproc: 'standardize',
        models: MODEL_OPTIONS.slice(),
        datasets: DATASET_OPTIONS.slice(),
        transports: ['raw'],
        runs: 5,
        epochs: null,
        train_samples: 128,
        test_samples: 64,
      });
    } else if (profile === 'gold_raw') {
      Object.assign(m, {
        name: 'esp32-paper-gold-raw-ondevice',
        smoke: true,
        serial_adapter_benchmark: true,
        study: true,
        data_pipeline: 'onchip_online_preproc',
        online_preproc: 'standardize',
        models: MODEL_OPTIONS.slice(),
        datasets: DATASET_OPTIONS.slice(),
        transports: ['raw'],
        runs: 10,
        epochs: null,
        train_samples: null,
        test_samples: null,
      });
    } else if (profile === 'resume') {
      Object.assign(m, {
        name: 'esp32-paper-resume-remaining',
        smoke: false,
        serial_adapter_benchmark: false,
        study: true,
        models: MODEL_OPTIONS.slice(),
        datasets: DATASET_OPTIONS.slice(),
        transports: m.data_pipeline === 'onchip_online_preproc' ? ['raw'] : ['bitpack'],
        runs: Math.max(1, Number(m.runs || 3)),
      });
    }
    return m;
  }

  function collectMeta() {
    if (!formEl) return window._expMeta || defaults();
    const g = id => formEl.querySelector('#' + id);
    const checked = name => [...formEl.querySelectorAll(`input[name="${name}"]:checked`)].map(x => x.value);
    const optInt = id => {
      const raw = g(id)?.value;
      if (raw === undefined || raw === null || String(raw).trim() === '') return null;
      const n = parseInt(raw, 10);
      return Number.isFinite(n) && n > 0 ? n : null;
    };
    const dataPipeline = g('exp-data-pipeline')?.value || 'host_preprocessed';
    return {
      kind: g('exp-kind')?.value || 'esp32_paper',
      profile: g('exp-profile')?.value || 'pilot',
      name: g('exp-name')?.value || 'experiment',
      notes: g('exp-notes')?.value || '',
      device: g('exp-device')?.value || '',
      data_pipeline: dataPipeline,
      online_preproc: g('exp-online-preproc')?.value || 'standardize',
      twine_bits: parseInt(g('exp-twine-bits')?.value, 10) || 1,
      thermometer_bits: parseInt(g('exp-thermometer-bits')?.value, 10) || 6,
      build: !!g('exp-build')?.checked,
      flash: !!g('exp-flash')?.checked,
      smoke: !!g('exp-smoke')?.checked,
      serial_adapter_benchmark: !!g('exp-serial-adapter-benchmark')?.checked,
      study: !!g('exp-study')?.checked,
      models: checked('exp-models'),
      datasets: checked('exp-datasets'),
      transports: dataPipeline === 'onchip_online_preproc' ? ['raw'] : checked('exp-transports'),
      runs: parseInt(g('exp-runs')?.value, 10) || 1,
      epochs: optInt('exp-epochs'),
      tree_epochs: parseInt(g('exp-tree-epochs')?.value, 10) || 1,
      nn_epochs: parseInt(g('exp-nn-epochs')?.value, 10) || 20,
      train_samples: optInt('exp-train-samples'),
      test_samples: optInt('exp-test-samples'),
      seed: parseInt(g('exp-seed')?.value, 10) || 42,
      safe_checksum: g('exp-checksum')?.checked !== false,
      mcu_transport: g('exp-mcu-transport')?.value || 'python',
      dry_run: !!g('exp-dry')?.checked,
      log_rate_hz: parseInt(g('exp-rate')?.value, 10) || 1000,
      voltage: parseInt(g('exp-volt')?.value, 10) || 3300,
      dut_power: g('exp-dut')?.checked !== false,
      all_off: g('exp-alloff')?.checked !== false,
      advanced: !!g('exp-advanced')?.open,
    };
  }

  function renderForm() {
    if (!formEl) return;
    const m = window._expMeta || defaults();
    const preflight = renderSetupPreflightStrip(m);
    const presets = renderWorkflowPresets(m);
    const deviceOptions = ['<option value="">All five devices</option>']
      .concat(devicesList.map(d => {
        const owner = d.serial_owner;
        const suffix = owner && owner.owner !== 'console'
          ? ` - busy: ${owner.owner}`
          : d.console_open ? ' - UART open' : '';
        return `<option value="${esc(d.id)}" ${m.device === d.id ? 'selected' : ''}>${esc(d.name + suffix)}</option>`;
      }))
      .join('');
    formEl.innerHTML = `
      ${preflight}
      ${presets}
      <div class="setup-grid">
        <label class="field">Run type
          <select id="exp-kind">
            <option value="esp32_paper" ${m.kind !== 'custom' ? 'selected' : ''}>ESP32_Paper matrix</option>
            <option value="custom" ${m.kind === 'custom' ? 'selected' : ''}>Custom relay timeline</option>
          </select>
        </label>
        <input id="exp-profile" type="hidden" value="${esc(m.profile || 'pilot')}" />
        <label class="field span2">Name <input id="exp-name" value="${esc(m.name)}" /></label>
        <label class="field">Device <select id="exp-device">${deviceOptions}</select></label>
        <label class="field">Data pipeline
          <select id="exp-data-pipeline">
            <option value="host_preprocessed" ${m.data_pipeline !== 'onchip_online_preproc' ? 'selected' : ''}>Host preprocessed stream</option>
            <option value="onchip_online_preproc" ${m.data_pipeline === 'onchip_online_preproc' ? 'selected' : ''}>Raw stream + on-chip preproc</option>
          </select>
        </label>
        <label class="field">Runs <input id="exp-runs" type="number" min="1" max="100" value="${m.runs}" /></label>
        <label class="field">Rail (mV) <input id="exp-volt" type="number" min="800" max="5000" step="100" value="${m.voltage}" /></label>
      </div>

      <div class="quick-row">
        ${check('exp-build', 'Build', m.build)}
        ${check('exp-flash', 'Flash', m.flash)}
        ${check('exp-smoke', 'Smoke', m.smoke)}
        ${check('exp-serial-adapter-benchmark', 'Adapter bench', m.serial_adapter_benchmark)}
        ${check('exp-study', 'Study', m.study)}
      </div>

      <div class="matrix-picker">
        ${chipGroup('Models', 'exp-models', MODEL_OPTIONS, m.models)}
        ${chipGroup('Datasets', 'exp-datasets', DATASET_OPTIONS, m.datasets)}
        ${chipGroup('Transports', 'exp-transports', TRANSPORT_OPTIONS, m.transports, m.data_pipeline === 'onchip_online_preproc')}
      </div>

      <details id="exp-advanced" ${m.advanced ? 'open' : ''}>
        <summary>Advanced settings</summary>
        <div class="setup-grid advanced-grid">
          <label class="field span2">Notes <input id="exp-notes" value="${esc(m.notes)}" /></label>
          <label class="field">Online preproc
            <select id="exp-online-preproc" ${m.data_pipeline === 'onchip_online_preproc' ? '' : 'disabled'}>
              <option value="standardize" ${m.online_preproc === 'standardize' ? 'selected' : ''}>standardize</option>
              <option value="thermometer" ${m.online_preproc === 'thermometer' ? 'selected' : ''}>thermometer (on-device learned, paper parity)</option>
              <option value="twine" ${m.online_preproc === 'twine' ? 'selected' : ''}>twine</option>
              <option value="none" ${m.online_preproc === 'none' ? 'selected' : ''}>none</option>
            </select>
          </label>
          <label class="field">TWINE bits <input id="exp-twine-bits" type="number" min="1" max="8" value="${m.twine_bits}" /></label>
          <label class="field">Thermometer bits <input id="exp-thermometer-bits" type="number" min="1" max="8" value="${m.thermometer_bits ?? 6}" /></label>
          <label class="field">Log rate (Hz) <input id="exp-rate" type="number" min="1" max="100000" value="${m.log_rate_hz}" /></label>
          <label class="field">MCU backend
            <select id="exp-mcu-transport">
              <option value="python" ${m.mcu_transport !== 'rust' ? 'selected' : ''}>Python runner</option>
              <option value="rust" ${m.mcu_transport === 'rust' ? 'selected' : ''}>Rust sidecar (evidence-gated)</option>
            </select>
            <small>Rust requires esp32-streamer readiness, serial-open checks, phase-contract checks, and sidecar result ingestion.</small>
          </label>
          <label class="field">Seed <input id="exp-seed" type="number" value="${m.seed}" /></label>
          <label class="field">Epochs <input id="exp-epochs" type="number" min="1" placeholder="model default" value="${m.epochs || ''}" /></label>
          <label class="field">Tree epochs <input id="exp-tree-epochs" type="number" min="1" value="${m.tree_epochs}" /></label>
          <label class="field">NN/TM epochs <input id="exp-nn-epochs" type="number" min="1" value="${m.nn_epochs}" /></label>
          <label class="field">Train cap <input id="exp-train-samples" type="number" min="1" placeholder="full" value="${m.train_samples || ''}" /></label>
          <label class="field">Test cap <input id="exp-test-samples" type="number" min="1" placeholder="full" value="${m.test_samples || ''}" /></label>
          ${check('exp-checksum', 'Serial checksum', m.safe_checksum)}
          ${check('exp-dut', 'Power DUT', m.dut_power)}
          ${check('exp-alloff', 'All off at end', m.all_off)}
          ${check('exp-dry', 'Dry run', m.dry_run)}
        </div>
      </details>

      <details class="relay-timeline" ${m.kind === 'custom' ? 'open' : ''}>
        <summary>Custom relay timeline</summary>
        <div class="card-head mini"><h2>Steps</h2><button class="btn ghost small" id="btn-add-step">Add step</button></div>
        <div id="steps-list" class="steps"></div>
      </details>
    `;

    formEl.querySelectorAll('[data-preset]').forEach(button => {
      button.onclick = () => {
        window._expMeta = applyProfile(collectMeta(), button.dataset.preset);
        renderForm();
        persist();
      };
    });
    formEl.querySelector('#exp-data-pipeline').onchange = () => { window._expMeta = collectMeta(); renderForm(); persist(); };
    formEl.querySelector('#btn-add-step').onclick = () => { steps.push(defaultStep()); renderSteps(); persist(); };
    formEl.querySelectorAll('input,select,details').forEach(el => el.addEventListener('change', () => { window._expMeta = collectMeta(); persist(); }));
    formEl.querySelector('#exp-advanced').addEventListener('toggle', () => { window._expMeta = collectMeta(); persist(); });
    renderSteps();
  }

  function setupPreflightSummary(m) {
    const targets = m.device ? devicesList.filter(d => d.id === m.device) : devicesList;
    const expectedDeviceCount = m.device ? 1 : 5;
    const assigned = targets.filter(d => !!d.serial_port).length;
    const busy = targets.filter(d => d.serial_owner && d.serial_owner.owner !== 'console');
    const transports = m.data_pipeline === 'onchip_online_preproc' ? ['raw'] : (m.transports || []);
    const modelCount = Math.max(1, (m.models || []).length || 1);
    const datasetCount = Math.max(1, (m.datasets || []).length || 1);
    const transportCount = Math.max(1, transports.length || 1);
    const runs = Math.max(1, Number(m.runs || 1));
    const studyCells = (m.study ? targets.length * modelCount * datasetCount * transportCount : 0);
    const smokeCells = (m.smoke ? targets.length * modelCount : 0);
    const runCells = studyCells * runs;
    const ppk = benchStatus.ppk2 || {};
    const blockers = [];
    if (!m.device && targets.length !== expectedDeviceCount) blockers.push(`${targets.length}/${expectedDeviceCount} devices visible`);
    if (assigned < targets.length) blockers.push(`${targets.length - assigned} serial missing`);
    if (busy.length) blockers.push(`${busy.length} serial busy`);
    if (!m.dry_run && (m.flash || m.smoke || m.serial_adapter_benchmark || m.study) && !ppk.connected) blockers.push('PPK2 disconnected');
    const adapterCells = (m.serial_adapter_benchmark ? targets.length : 0);
    return {
      targets,
      expectedDeviceCount,
      assigned,
      busy,
      ppk,
      transports,
      modelCount,
      datasetCount,
      transportCount,
      runs,
      studyCells,
      smokeCells,
      adapterCells,
      runCells,
      blockers,
      status: blockers.length ? 'partial' : 'ok',
    };
  }

  function renderWorkflowPresets(m) {
    return `<div class="preset-grid">
      ${WORKFLOW_PRESETS.map(preset => {
        const candidate = applyProfile(m, preset.id);
        const estimate = setupPreflightSummary(candidate);
        const active = (m.profile || 'pilot') === preset.id;
        const pipeline = candidate.data_pipeline === 'onchip_online_preproc' ? 'raw on-chip' : 'host stream';
        const note = [
          `${estimate.targets.length || estimate.expectedDeviceCount} device${(estimate.targets.length || estimate.expectedDeviceCount) === 1 ? '' : 's'}`,
          `${estimate.smokeCells} smoke`,
          `${estimate.adapterCells} adapter`,
          `${estimate.studyCells} study`,
          `${estimate.runCells} runs`,
          pipeline,
        ].join(' · ');
        return `<button type="button" class="preset-card ${active ? 'active' : ''}" data-preset="${esc(preset.id)}" title="${esc(note)}">
          <b>${esc(preset.title)}</b>
          <small>${esc(note)}</small>
        </button>`;
      }).join('')}
    </div>`;
  }

  function renderSetupPreflightStrip(m) {
    const p = setupPreflightSummary(m);
    const busyTitle = p.busy.map(d => `${d.name}: ${d.serial_owner?.owner || '-'}${d.serial_owner?.detail ? ` (${d.serial_owner.detail})` : ''}`).join('\n');
    const ppkText = p.ppk.connected
      ? `${p.ppk.mode || 'source'}${p.ppk.dut_power ? ' DUT on' : ' DUT off'}`
      : 'disconnected';
    const cellText = `${p.smokeCells} smoke · ${p.adapterCells} adapter · ${p.studyCells} study · ${p.runCells} run`;
    return `
      <div class="contract-strip ${esc(p.status)}" title="${esc(p.blockers.join('\n') || 'ready for selected setup')}">
        <span>Preflight <b>${esc(p.status)}</b></span>
        <span>devices <b>${esc(p.targets.length)}/${esc(p.expectedDeviceCount)}</b></span>
        <span>serial <b>${esc(p.assigned)}/${esc(p.targets.length)}</b></span>
        <span title="${esc(busyTitle)}">busy <b>${esc(p.busy.length)}</b></span>
        <span>PPK2 <b>${esc(ppkText)}</b></span>
        <span>pipeline <b>${esc(m.data_pipeline || '-')}</b></span>
        <span>cells <b>${esc(cellText)}</b></span>
      </div>`;
  }

  function renderSteps() {
    const list = formEl?.querySelector('#steps-list');
    if (!list) return;
    list.innerHTML = '';
    steps.forEach((step, i) => {
      const el = document.createElement('div');
      el.className = 'step step-row';
      el.innerHTML = `
        <span class="idx">#${i + 1}</span>
        <input data-k="label" placeholder="label" value="${esc(step.label)}" />
        <input data-k="duration_s" type="number" min="0.1" step="0.5" value="${step.duration_s}" title="duration seconds" />
        <div class="step-relays"></div>
        <button class="btn ghost small" data-act="dup">Copy</button>
        <button class="btn danger small" data-act="del">Del</button>`;
      const chips = el.querySelector('.step-relays');
      for (const r of relayMeta) {
        const on = !!step.relays[r.channel];
        const chip = document.createElement('button');
        chip.type = 'button';
        chip.className = 'chip' + (on ? ' on' : '');
        chip.textContent = String(r.channel);
        chip.title = r.name;
        chip.onclick = () => { step.relays[r.channel] = !step.relays[r.channel]; renderSteps(); persist(); };
        chips.appendChild(chip);
      }
      el.querySelector('[data-k="label"]').onchange = e => { step.label = e.target.value; persist(); };
      el.querySelector('[data-k="duration_s"]').onchange = e => { step.duration_s = parseFloat(e.target.value) || 1; persist(); };
      el.querySelector('[data-act="del"]').onclick = () => { steps.splice(i, 1); if (!steps.length) steps.push(defaultStep()); renderSteps(); persist(); };
      el.querySelector('[data-act="dup"]').onclick = () => { steps.splice(i + 1, 0, JSON.parse(JSON.stringify(step))); renderSteps(); persist(); };
      list.appendChild(el);
    });
  }

  function buildDefinition() {
    const m = collectMeta();
    const def = {
      name: m.name,
      notes: m.notes,
      log_rate_hz: m.log_rate_hz,
      ppk2: { mode: 'source', source_voltage_mv: m.voltage },
      dut_power: m.dut_power,
      all_off_on_finish: m.all_off,
      steps: m.kind === 'custom' ? steps.map(s => ({ label: s.label, duration_s: s.duration_s, relays: s.relays })) : [],
    };
    if (m.kind !== 'custom') {
      const workload = {
        project: 'esp32_paper',
        schema_version: 1,
        device: m.device || null,
        data_pipeline: m.data_pipeline,
        online_preproc: m.data_pipeline === 'onchip_online_preproc' ? m.online_preproc : 'none',
        twine_bits: m.twine_bits,
        build: m.build,
        flash: m.flash,
        smoke: m.smoke,
        serial_adapter_benchmark: m.serial_adapter_benchmark,
        study: m.study,
        models: m.models.length ? m.models : ['TM_BO'],
        datasets: m.datasets.length ? m.datasets : ['UKMNCT_IIoT_FDIA'],
        transports: m.data_pipeline === 'onchip_online_preproc' ? ['raw'] : (m.transports.length ? m.transports : ['bitpack']),
        runs: m.runs,
        tree_epochs: m.tree_epochs,
        nn_epochs: m.nn_epochs,
        train_samples: m.train_samples,
        test_samples: m.test_samples,
        seed: m.seed,
        safe_checksum: m.safe_checksum,
        mcu_transport: m.mcu_transport || 'python',
        dry_run: m.dry_run,
      };
      if (m.epochs) workload.epochs = m.epochs;
      if (!workload.train_samples) delete workload.train_samples;
      if (!workload.test_samples) delete workload.test_samples;
      def.workload = workload;
    }
    return def;
  }

  async function run() {
    if (submitting) return;
    const def = buildDefinition();
    if (!def.steps.length && !def.workload) {
      App.toast('Add a relay timeline or choose ESP32_Paper matrix', 'err');
      return;
    }
    if (def.workload) {
      const targets = def.workload.device
        ? devicesList.filter(d => d.id === def.workload.device)
        : devicesList;
      const busy = targets.find(d => d.serial_owner && d.serial_owner.owner !== 'console');
      if (busy) {
        App.toast(`${busy.name} serial is busy: ${busy.serial_owner.owner}`, 'err');
        return;
      }
    }
    submitting = true;
    renderStatus(lastStatus);
    try {
      const res = await API.submitExperimentJob(def, `ui-${Date.now()}`);
      activeJobId = res.job_id;
      selectedJobId = res.job_id;
      activeRunMcu = def.workload?.mcu_transport || 'python';
      logOffsets[activeJobId] = 0;
      termEl.textContent = '';
      appendTerminal(`[job] ${activeJobId} submitted\n`);
      App.toast('Experiment job submitted', 'ok');
      App.charts.exp.clear();
      await loadJobs();
    } catch (e) {
      App.toast(e.message, 'err');
    } finally {
      submitting = false;
      renderStatus(lastStatus);
    }
  }

  async function stop() {
    try {
      if (activeJobId) await API.stopExperimentJob(activeJobId);
      else await API.stopExperiment();
    } catch (e) {
      App.toast(e.message, 'err');
    }
  }

  async function resumeJob(jobId) {
    if (!jobId || submitting) return;
    submitting = true;
    renderStatus(lastStatus);
    try {
      const res = await API.resumeExperimentJob(jobId, `ui-resume-${Date.now()}`);
      activeJobId = res.job_id;
      selectedJobId = res.job_id;
      logOffsets[activeJobId] = 0;
      termEl.textContent = '';
      appendTerminal(`[job] ${activeJobId} resumed from ${jobId}\n`);
      App.toast('Resume job submitted', 'ok');
      await loadJobs();
    } catch (e) {
      App.toast(e.message, 'err');
    } finally {
      submitting = false;
      renderStatus(lastStatus);
    }
  }

  function renderStatus(st) {
    if (!statusEl) return;
    st = st || { state: 'idle' };
    lastStatus = st;
    const running = st.state === 'running';
    activeJobId = st.job_id || activeJobId;
    document.getElementById('btn-exp-run').disabled = running || submitting;
    document.getElementById('btn-exp-stop').disabled = !running;
    const stepPct = st.step_duration_s ? Math.min(100, (st.step_elapsed_s / st.step_duration_s) * 100) : (running ? 0 : 0);
    const overall = st.total_steps ? ((Math.max(0, st.current_step - 1) + (stepPct / 100)) / st.total_steps) * 100 : 0;
    statusEl.innerHTML = `
      <div class="run-title">
        <span class="badge ${esc(st.state)}">${esc(String(st.state || 'idle')).toUpperCase()}</span>
        <b>${esc(st.name || 'No run')}</b>
        ${st.job_id ? `<span class="muted">${esc(st.job_id)}</span>` : ''}
        <span class="fw-chip">MCU ${esc(activeRunMcu || window._expMeta?.mcu_transport || 'python')}</span>
      </div>
      <div class="progress"><div style="width:${overall.toFixed(1)}%"></div></div>
      <div class="statline">
        <span>Phase <b>${esc(st.step_label || '-')}</b></span>
        <span>Step <b>${st.current_step || 0}/${st.total_steps || 0}</b></span>
        <span>Elapsed <b>${Number(st.elapsed_s || 0).toFixed(1)}s</b></span>
        <span>Rows <b>${st.samples_written || 0}</b></span>
        ${st.csv_file ? `<span>CSV <b>${esc(st.csv_file)}</b></span>` : ''}
      </div>
      ${renderStartupSafetyStrip()}
      ${renderContractStrip()}`;
    if (st.meta_file && st.state !== 'running' && st.meta_file !== lastMetaFile) {
      lastMetaFile = st.meta_file;
      showRecordingMeta(st.meta_file);
    }
  }

  function renderStartupSafetyStrip() {
    const evidence = startupReconciliation;
    if (!evidence) return '';
    const safe = evidence.safe_state || {};
    const checks = [
      ['Relays', safe.relays_off],
      ['BOOT', safe.boot_lines_low],
      ['PPK2', safe.measurement_stopped_if_started],
      ['DUT', safe.dut_power_policy_applied],
      ['Serial', safe.serial_consoles_closed],
    ];
    const status = evidence.status || 'missing';
    const deadLocks = safe.serial_dead_locks_removed ?? 0;
    const liveLocks = safe.serial_live_external_locks ?? 0;
    const title = [
      `started=${evidence.started_at || '-'}`,
      `finished=${evidence.finished_at || '-'}`,
      `recovered_jobs=${evidence.recovered_interrupted_jobs ?? 0}`,
      `event_log=${evidence.event_log?.jsonl_file || '-'}`,
      `errors=${Array.isArray(evidence.errors) ? evidence.errors.length : 0}`,
    ].join('\n');
    return `
      <div class="contract-strip ${esc(status)}" title="${esc(title)}">
        <span>Startup safety <b>${esc(status)}</b></span>
        ${checks.map(([name, ok]) => `<span>${esc(name)} <b>${ok === true ? 'ok' : ok === false ? 'check' : '-'}</b></span>`).join('')}
        <span>locks <b>${esc(deadLocks)} stale / ${esc(liveLocks)} live</b></span>
      </div>`;
  }

  function renderContractStrip() {
    const transport = schemaContracts?.['esp32-paper-transport-abi.v1'];
    const workload = schemaContracts?.['esp32-paper-workload-report.v1'];
    const verification = schemaContracts?.['esp32-paper-verification-cache.v1'];
    const devices = schemaContracts?.['esp32-paper-device-profiles.v1'];
    const metrics = schemaContracts?.['esp32-paper-metric-catalog.v1'];
    const requirements = schemaContracts?.['esp32-paper-requirement-trace.v1'];
    if (schemaContracts?._error) {
      return `<div class="contract-strip failed"><span>Contracts <b>unavailable</b></span><span>${esc(schemaContracts._error)}</span></div>`;
    }
    if (!transport && !workload && !verification && !devices && !metrics && !requirements) {
      return '<div class="contract-strip pending"><span>Contracts <b>loading</b></span></div>';
    }
    const validation = transport?.validation || {};
    const status = validation.status || 'unknown';
    const errors = Array.isArray(validation.errors) ? validation.errors : [];
    const transportHash = transport?.schema?.manifest_sha256 || '';
    const workloadHash = workload?.schema?.sha256 || '';
    const verificationHash = verification?.schema?.sha256 || '';
    const deviceHash = devices?.schema?.manifest_sha256 || '';
    const metricHash = metrics?.schema?.manifest_sha256 || '';
    const requirementHash = requirements?.schema?.manifest_sha256 || '';
    const overhead = transport?.manifest?.optimization_contract?.checksummed_frame_overhead_bytes;
    const coalesced = transport?.manifest?.optimization_contract?.coalesced_payload_max_bytes;
    const bounds = transport?.manifest?.runtime_bounds || {};
    const txLockMs = bounds.tx_lock_timeout_ms?.value;
    const decoderCap = bounds.decoder_default_capacity_bytes?.value;
    const serviceBudget = bounds.transport_service_frame_budget?.value;
    const syncResendMs = bounds.sync_silence_resend_interval_ms?.value;
    const syncBackoffMs = bounds.sync_incomplete_backoff_ms?.value;
    return `
      <div class="contract-strip ${esc(status)}">
        <span>Transport ABI <b>${esc(status)}</b></span>
        ${errors.length ? `<span title="${esc(errors.join('\n'))}">errors ${esc(errors.length)}</span>` : ''}
        <span>wire ${esc(overhead ?? '-') }B</span>
        <span>coalesce ${esc(coalesced ?? '-') }B</span>
        <span title="${esc(bounds.tx_lock_timeout_ms?.reason || '')}">txlock ${esc(txLockMs ?? '-') }ms</span>
        <span title="${esc(bounds.decoder_default_capacity_bytes?.reason || '')}">rxcap ${esc(decoderCap ?? '-') }B</span>
        <span title="${esc(bounds.transport_service_frame_budget?.reason || '')}">svc ${esc(serviceBudget ?? '-') }f</span>
        <span title="${esc(bounds.sync_silence_resend_interval_ms?.reason || '')}">sync ${esc(syncResendMs ?? '-') }ms</span>
        <span title="${esc(bounds.sync_incomplete_backoff_ms?.reason || '')}">busy ${esc(syncBackoffMs ?? '-') }ms</span>
        <span>abi ${esc(shortHash(transportHash))}</span>
        <span>schema ${esc(shortHash(workloadHash))}</span>
        <span>verify ${esc(shortHash(verificationHash))}</span>
        <span>devices ${esc(shortHash(deviceHash))}</span>
        <span>metrics ${esc(shortHash(metricHash))}</span>
        <span>reqs ${esc(shortHash(requirementHash))}</span>
      </div>`;
  }

  function onJob(msg) {
    if (msg?.job?.job_id) activeJobId = msg.job.job_id;
    if (msg?.job?.definition?.workload?.mcu_transport) activeRunMcu = msg.job.definition.workload.mcu_transport;
  }

  function onJobLog(msg) {
    if (!msg || (!msg.stream && msg.type !== 'workload_output')) return;
    const stream = msg.stream || 'workload';
    if (msg.job_id) {
      activeJobId = msg.job_id;
      logOffsets[logOffsetKey(msg.job_id, stream)] = msg.next_offset ?? logOffsets[logOffsetKey(msg.job_id, stream)] ?? 0;
    }
    if (selectedJobId && msg.job_id && msg.job_id !== selectedJobId) return;
    if (!selectedJobId && msg.job_id) selectedJobId = msg.job_id;
    if (stream !== selectedLogStream) return;
    const label = msg.label ? `[${msg.label}] ` : '';
    appendTerminal(`${label}${msg.text || ''}`);
  }

  function selectedJobIsActive() {
    if (!selectedJobId) return false;
    const job = jobs.find(j => j.job_id === selectedJobId);
    return ACTIVE_JOB_STATUSES.has(job?.status || '');
  }

  function startLogCatchupPolling() {
    if (logCatchupTimer) return;
    logCatchupTimer = setInterval(() => {
      catchUpSelectedJobLog();
    }, 2000);
  }

  async function catchUpSelectedJobLog() {
    if (!selectedJobId || !selectedJobIsActive() || logCatchupInFlight) return;
    logCatchupInFlight = true;
    try {
      const offsetKey = logOffsetKey(selectedJobId, selectedLogStream);
      const offset = logOffsets[offsetKey] || 0;
      const log = await API.experimentJobLog(selectedJobId, selectedLogStream, offset, 65536);
      if (log.job_id && log.job_id !== selectedJobId) return;
      logOffsets[offsetKey] = log.next_offset ?? logOffsets[offsetKey] ?? 0;
      if (log.text) appendTerminal(log.text);
    } catch (e) {
      // Missed terminal catch-up should never break the experiment cockpit.
    } finally {
      logCatchupInFlight = false;
    }
  }

  function onExternalOutput(kind, text) {
    appendTerminal(`[${kind}] ${text}`);
  }

  function appendTerminal(text) {
    if (!termEl || !text) return;
    terminalRawText += text;
    if (terminalRawText.length > 240000) terminalRawText = terminalRawText.slice(-160000);
    renderTerminalText();
    if (!terminalPaused) termEl.scrollTop = termEl.scrollHeight;
  }

  function renderTerminalText() {
    if (!termEl) return;
    const needle = (logSearchEl?.value || '').trim().toLowerCase();
    if (!needle) {
      termEl.textContent = terminalRawText;
      return;
    }
    termEl.textContent = terminalRawText
      .split('\n')
      .filter(line => line.toLowerCase().includes(needle))
      .join('\n');
  }

  function logOffsetKey(jobId, stream) {
    return `${jobId || ''}:${stream || 'workload'}`;
  }

  async function loadSelectedJobLog(jobId, stream = selectedLogStream, reset = true) {
    if (!jobId) return;
    const size = Number(logStreamMeta[stream]?.size_bytes || 0);
    const offset = size > 262144 ? size - 262144 : 0;
    const log = await API.experimentJobLog(jobId, stream, offset, 262144);
    if (reset) {
      const prefix = offset > 0 ? `[showing final ${fmtBytes(262144)} of ${fmtBytes(size)}]\n` : '';
      terminalRawText = prefix + (log.text || '');
      renderTerminalText();
    }
    logOffsets[logOffsetKey(jobId, stream)] = log.next_offset || 0;
    if (!terminalPaused) termEl.scrollTop = termEl.scrollHeight;
  }

  async function refreshLogStreams(job) {
    if (!logStreamEl || !job?.job_id) return;
    const standard = ['workload', 'runner', 'stdout', 'stderr', 'device', 'flash', 'power'];
    let streams = standard.map(stream => ({ stream }));
    logStreamMeta = {};
    try {
      const response = await API.experimentJobLogStreams(job.job_id);
      const seen = new Set(standard);
      for (const item of response.streams || []) {
        if (!item?.stream || seen.has(item.stream)) continue;
        streams.push(item);
        seen.add(item.stream);
      }
      streams = streams.map(item => {
        const found = (response.streams || []).find(s => s.stream === item.stream);
        return found || item;
      });
    } catch (e) {
      const logs = job.logs || {};
      for (const stream of Object.keys(logs)) {
        if (!streams.some(item => item.stream === stream)) streams.push({ stream, ...logs[stream] });
      }
    }
    for (const item of streams) logStreamMeta[item.stream] = item;
    if (!streams.some(item => item.stream === selectedLogStream)) selectedLogStream = 'workload';
    logStreamEl.innerHTML = streams.map(item => {
      const size = item.size_bytes != null ? ` (${fmtBytes(item.size_bytes)})` : '';
      return `<option value="${esc(item.stream)}" ${item.stream === selectedLogStream ? 'selected' : ''}>${esc(item.stream)}${esc(size)}</option>`;
    }).join('');
  }

  async function downloadSelectedLog() {
    if (!selectedJobId) return;
    const a = document.createElement('a');
    a.href = API.experimentJobLogDownloadUrl(selectedJobId, selectedLogStream);
    a.download = `${selectedJobId}.${selectedLogStream}.log`;
    document.body.appendChild(a);
    a.click();
    a.remove();
  }

  async function loadJobs() {
    try {
      const [jobList, comparisons] = await Promise.all([
        API.experimentJobs(),
        API.experimentPipelineComparisons().catch(() => null),
      ]);
      jobs = Array.isArray(jobList) ? jobList : [];
      pipelineComparisonSummary = comparisons;
      const previousSelection = selectedJobId;
      const nextSelection = selectedJobId && jobs.some(j => j.job_id === selectedJobId)
        ? selectedJobId
        : jobs[0]?.job_id;
      renderResultsShell();
      if (nextSelection) {
        await showJob(nextSelection, { reloadLog: !previousSelection });
      }
    } catch (e) {
      if (resultsEl) resultsEl.innerHTML = `<p class="muted">${esc(e.message)}</p>`;
    }
  }

  async function showRecordingMeta(metaFile) {
    try {
      const meta = await API.recordingMeta(metaFile);
      meta.meta_file = metaFile;
      renderMetaResults(meta);
    } catch (e) {
      App.toast(e.message, 'err');
    }
  }

  async function showJob(jobId, options = {}) {
    try {
      const reloadLog = options.reloadLog !== false;
      const job = await API.experimentJob(jobId);
      activeJobId = jobId;
      selectedJobId = jobId;
      await refreshLogStreams(job);
      if (reloadLog) {
        await loadSelectedJobLog(jobId, selectedLogStream, true);
      }
      const metaFile = job.result?.meta_file || job.recording?.meta_file;
      if (job.workload_report) renderJobWorkloadReport(job);
      else if (job.recovery?.recovered_workload_report?.summary) renderRecoveredJobWorkloadReport(job);
      else if (metaFile) await showRecordingMeta(metaFile);
      else renderJobOnly(job);
    } catch (e) {
      App.toast(e.message, 'err');
    }
  }

  function renderResultsShell() {
    if (!resultsEl) return;
    if (!jobs.length) {
      resultsEl.innerHTML = '<p class="muted">No jobs yet. Submit a smoke or study run to populate this matrix.</p>';
      return;
    }
    const recent = jobs.slice(0, 6);
    resultsEl.innerHTML = `
      <div class="job-strip">
        ${recent.map(j => `
          <button class="job-card ${j.job_id === selectedJobId ? 'active' : ''}" data-job="${esc(j.job_id)}">
            <span class="badge ${esc(j.status || 'idle')}">${esc(j.status || 'unknown')}</span>
            <b>${esc(j.definition?.name || j.job_id)}</b>
            <small>${esc([
              j.definition?.workload?.data_pipeline,
              j.definition?.workload?.mcu_transport,
              j.created_at,
            ].filter(Boolean).join(' · '))}</small>
          </button>`).join('')}
      </div>
      <div class="muted">Opening the newest job. Pick another run to switch the matrix and terminal output.</div>`;
    resultsEl.querySelectorAll('[data-job]').forEach(b => b.onclick = () => showJob(b.dataset.job));
  }

  function renderJobOnly(job) {
    if (!resultsEl) return;
    resultsEl.innerHTML = `
      <div class="result-summary">
        <div><label>Status</label><b>${esc(job.status)}</b></div>
        <div><label>Job</label><b>${esc(job.job_id)}</b></div>
        <div><label>Created</label><b>${esc(job.created_at || '-')}</b></div>
      </div>
      ${renderRecoverySummary(job.recovery)}
      <pre class="json-preview">${esc(JSON.stringify(job.result || job, null, 2))}</pre>`;
    bindRecoveryActions();
  }

  function renderJobWorkloadReport(job) {
    const report = job.workload_report || {};
    const summary = report.summary || {};
    const runs = summary.runs || {};
    const partial = job.result?.partial_workload_report || {};
    renderMetaResults({
      name: job.definition?.name || job.job_id,
      run_id: job.job_id,
      state: job.status || report.status || 'unknown',
      duration_s: 0,
      samples: runs.total || runs.successful || summary.result_files || 0,
      workload: job.definition?.workload || report.request || {},
      workload_report: report,
      meta_file: partial.file || '',
      recovery: job.recovery || {},
      power_summary: report.bench_power_summary || [],
    });
  }

  function renderRecoveredJobWorkloadReport(job) {
    const recovered = job.recovery?.recovered_workload_report || {};
    renderJobWorkloadReport({
      ...job,
      workload_report: recovered,
      result: {
        ...(job.result || {}),
        partial_workload_report: {
          file: recovered.file || job.result?.partial_workload_report?.file || '',
        },
      },
    });
  }

  function renderMetaResults(meta) {
    if (!resultsEl) return;
    const report = meta.workload_report || {};
    const rows = report.summary?.metrics || [];
    const evidence = report.summary?.evidence_matrix || {};
    const firmwareFreshness = firmwareFreshnessByDevice(report);
    const displayRows = matrixDisplayRows(rows, evidence)
      .map(row => ({ ...row, firmware_freshness: firmwareFreshness.get(row.device) || row.firmware_freshness }));
    const matrix = report.summary?.matrix_completeness || {};
    const serialAvailability = report.serial_availability || {};
    const serialPreflight = report.serial_preflight || {};
    const audit = report.summary?.evaluation_audit || {};
    const localComparisons = report.summary?.pipeline_comparisons || [];
    const usingCrossJobComparisons = !localComparisons.length && !!pipelineComparisonSummary?.comparisons?.length;
    const comparisons = localComparisons.length ? localComparisons : (pipelineComparisonSummary?.comparisons || []);
    const pipelineDiagnostics = report.summary?.pipeline_comparison_diagnostics || [];
    const localMcuComparisons = report.summary?.mcu_transport_comparisons || [];
    const mcuComparisons = localMcuComparisons.length
      ? localMcuComparisons
      : (pipelineComparisonSummary?.mcu_transport_comparisons || []);
    const mcuDiagnostics = localMcuComparisons.length
      ? (report.summary?.mcu_transport_comparison_diagnostics || [])
      : (report.summary?.mcu_transport_comparison_diagnostics || pipelineComparisonSummary?.mcu_transport_diagnostics || []);
    const mcuInfo = report.mcu_transport || {};
    const requestedMcu = mcuInfo.backend || meta.workload?.mcu_transport || rows[0]?.mcu_transport_backend || 'python';
    const artifacts = [
      meta.csv_file ? `<a class="btn small primary" href="${API.downloadUrl(meta.csv_file)}" download>CSV</a>` : '',
      meta.meta_file ? `<button class="btn small ghost" data-copy-meta="${esc(meta.meta_file)}">Meta</button>` : '',
      meta.uart_file ? `<span class="fw-chip">${esc(meta.uart_file)}</span>` : '',
    ].join('');
    resultsEl.innerHTML = `
      <div class="result-summary">
        <div><label>Run</label><b>${esc(meta.name || meta.run_id)}</b></div>
        <div><label>State</label><b>${esc(meta.state)}</b></div>
        <div><label>Duration</label><b>${Number(meta.duration_s || 0).toFixed(1)}s</b></div>
        <div><label>Rows</label><b>${meta.samples || 0}</b></div>
        <div><label>Pipeline</label><b>${esc(report.experiment_design?.data_pipeline || meta.workload?.data_pipeline || '-')}</b></div>
        <div><label>MCU backend</label><b>${esc(requestedMcu)}</b>${mcuInfo.status ? `<small class="cell-subtle">${esc(mcuInfo.status)}</small>` : ''}</div>
      </div>
      <div class="row gap artifact-row">${artifacts}</div>
      ${renderRecoverySummary(meta.recovery)}
      ${renderRunBlockers(report, meta)}
      ${renderRemainingBenchProof(report.summary?.remaining_bench_proof || {})}
      ${renderFaultDrillEvidence(report.fault_drills || {})}
      ${renderBenchExecutionGroups(report.bench_execution_plan || report.readiness?.bench_execution_plan || {})}
      ${renderMetricHighlights(displayRows, report, meta)}
      ${renderEvidenceMatrixSummary(evidence)}
      ${renderMcuTransportReadiness(mcuInfo)}
      ${renderBuildCacheSummary(report)}
      ${renderMetricMatrix(displayRows, !!(evidence.cells || []).length)}
      ${renderPipelineComparisons(comparisons, usingCrossJobComparisons ? pipelineComparisonSummary : null, pipelineDiagnostics)}
      ${renderMcuTransportComparisons(mcuComparisons, mcuDiagnostics)}
      ${renderSerialAvailability(serialAvailability)}
      ${renderSerialPreflight(serialPreflight)}
      ${renderMatrixCompleteness(matrix)}
      ${renderCertificationVerdict(audit.verdict || {})}
      ${renderAudit(audit)}
      ${renderPowerPhases(meta.power_summary || [])}`;
    resultsEl.querySelectorAll('[data-copy-meta]').forEach(b => b.onclick = () => navigator.clipboard?.writeText(b.dataset.copyMeta));
    bindRecoveryActions();
    bindMatrixViewTabs();
  }

  function bindRecoveryActions() {
    if (!resultsEl) return;
    resultsEl.querySelectorAll('[data-resume-job]').forEach(button => {
      button.onclick = () => resumeJob(button.dataset.resumeJob);
    });
  }

  function renderMcuTransportReadiness(info) {
    if (!info || info.backend !== 'rust') return '';
    const preflight = info.preflight || {};
    const serialChecks = info.serial_open_checks || {};
    const readyChecks = info.ready_checks || {};
    const ownership = info.sidecar_serial_ownership || {};
    const checks = Object.entries(serialChecks.checks || {});
    const ready = Object.entries(readyChecks.checks || {});
    return `
      <div class="evidence-panel ${esc(readyChecks.status || serialChecks.status || preflight.status || info.status || 'missing')}">
        <div>
          <label>Rust sidecar readiness</label>
          <b>${esc(info.status || 'unknown')}</b>
          <small>preflight ${esc(preflight.status || 'missing')} · serial ${esc(serialChecks.status || 'missing')} · ready ${esc(readyChecks.status || 'missing')}</small>
        </div>
        <div>
          <label>Serial-open checks</label>
          <b>${esc(serialChecks.ok_count || 0)} ok / ${esc(serialChecks.failed_count || 0)} failed</b>
          <small>${esc(ownership.lock_contract || 'serial-port-lock.v1')} · ${esc(ownership.contention_reporting || 'lock evidence')}</small>
        </div>
        <div>
          <label>READY checks</label>
          <b>${esc(readyChecks.ok_count || 0)} ok / ${esc(readyChecks.failed_count || 0)} failed</b>
          <small>firmware protocol sync at runner baud</small>
        </div>
        ${checks.length ? `<div class="evidence-detail">
          ${checks.slice(0, 8).map(([name, check]) => `<span class="${esc(check.status || 'missing')}" title="${esc([
            check.serial_port || '',
            check.runner_baud ? `${check.runner_baud} baud` : '',
            (check.errors || []).join(', '),
          ].filter(Boolean).join('\\n'))}">${esc(name)} ${esc(check.status || 'missing')}</span>`).join('')}
        </div>` : ''}
        ${ready.length ? `<div class="evidence-detail">
          ${ready.slice(0, 8).map(([name, check]) => `<span class="${esc(check.status || 'missing')}" title="${esc([
            check.serial_port || '',
            check.runner_baud ? `${check.runner_baud} baud` : '',
            (check.ready_check?.status || ''),
            (check.errors || []).join(', '),
          ].filter(Boolean).join('\\n'))}">${esc(name)} READY ${esc(check.status || 'missing')}</span>`).join('')}
        </div>` : ''}
      </div>`;
  }

  function renderRecoveryCellList(label, cells, className) {
    if (!Array.isArray(cells) || !cells.length) return '';
    return `<div class="recovery-cell-group">
      <label>${esc(label)}</label>
      <div class="evidence-detail">
        ${cells.slice(0, 12).map(cell => `<span class="${esc(className)}" title="${esc([
          cell.reason || '',
          cell.missing_ranges?.length ? `missing=${JSON.stringify(cell.missing_ranges)}` : '',
          cell.exhaustion_blockers?.length ? `blockers=${cell.exhaustion_blockers.join(',')}` : '',
          cell.result_files?.length ? `results=${cell.result_files.join(',')}` : '',
        ].filter(Boolean).join('\\n'))}">${esc(cell.id || cell.reason || '-')}</span>`).join('')}
      </div>
    </div>`;
  }

  function renderRecoveryWorkbench(projection, resumePayload) {
    if (!projection?.schema) return '';
    const plan = projection.next_run_plan || resumePayload?.next_run_plan || {};
    const ignored = projection.ignored_cells || [];
    return `<div class="recovery-workbench">
      <div class="recovery-plan">
        <label>Next-run plan</label>
        <b>${esc(plan.recommended_action || 'inspect_recovery_projection')}</b>
        <small>${esc(plan.status || projection.status || 'unknown')}${plan.retry_cell_ids?.length ? ` · retry ${esc(plan.retry_cell_ids.length)}` : ''}${plan.remaining_cell_ids?.length ? ` · remaining ${esc(plan.remaining_cell_ids.length)}` : ''}${plan.blocked_cell_ids?.length ? ` · blocked ${esc(plan.blocked_cell_ids.length)}` : ''}</small>
      </div>
      ${renderRecoveryCellList('Reusable cells', projection.reusable_cells, 'ok')}
      ${renderRecoveryCellList('Remaining cells', projection.remaining_cells, 'partial')}
      ${renderRecoveryCellList('Failed cells', projection.failed_cells, 'failed')}
      ${renderRecoveryCellList('Blocked cells', projection.blocked_cells, 'missing')}
      ${ignored.length ? `<div class="recovery-cell-group">
        <label>Ignored cells</label>
        <div class="evidence-detail">
          ${ignored.slice(0, 12).map(cell => `<span class="unknown" title="${esc(cell.reason || '')}">${esc(cell.id || cell.reason || '-')}</span>`).join('')}
        </div>
      </div>` : ''}
    </div>`;
  }

  function renderRecoverySummary(recovery) {
    if (!recovery || !recovery.recovered) return '';
    const recovered = recovery.recovered_workload_report || {};
    const contract = recovered.recovery_contract || {};
    const projection = contract.recovery_projection || recovered.summary?.recovery_projection || {};
    const resumePayload = contract.resume_payload || recovered.summary?.resume_payload || {};
    const resumeJobId = resumePayload.source_job_id || recovery.source_job_id || selectedJobId;
    const canResume = !!(contract.resume_supported && resumePayload.schema_id && resumeJobId);
    const summary = recovered.summary || {};
    const publicationVerification = summary.publication_verification || {};
    const statuses = summary.evidence_statuses || {};
    const statusItems = [
      ['Matrix', summary.matrix_status],
      ['Transport', statuses.transport || summary.transport_performance_status],
      ['Power', statuses.power || summary.power_evidence_status],
      ['Resource', statuses.resource || summary.resource_efficiency_status],
      ['Cache', statuses.verification_cache || summary.verification_cache_status],
      ['Schema', statuses.schema || recovered.schema_validation_status],
      ['Runtime ABI', statuses.model_runtime || summary.model_runtime_contract_status],
      ['Zero-overhead ABI', statuses.zero_overhead_abi || summary.zero_overhead_abi_status],
      ['Lean ESP-IDF', statuses.lean_sdkconfig || summary.lean_sdkconfig_status],
      ['Bench proof', statuses.remaining_bench_proof || summary.remaining_bench_proof?.status],
      ['Publication', publicationVerification.publication_ready],
    ].filter(([, value]) => value != null);
    return `
      <div class="evidence-panel partial">
        <div>
          <label>Recovered evidence</label>
          <b>${esc(recovered.file ? 'partial report' : 'none')}</b>
          <small>${esc(recovery.previous_status || 'active')} interrupted${recovery.recovered_at ? ` · ${esc(recovery.recovered_at)}` : ''}</small>
        </div>
        <div>
          <label>Artifact</label>
          <b>${esc(recovered.status || (recovery.partial_result_available ? 'available' : 'missing'))}</b>
          <small>${esc(recovered.file || 'no workload report artifact')}${recovered.sha256 ? ` · ${esc(shortHash(recovered.sha256))}` : ''}${contract.status ? ` · recovery ${esc(contract.status)}` : ''}</small>
        </div>
        ${contract.schema ? `<div>
          <label>Recovery contract</label>
          <b>${esc(contract.status || 'missing')}</b>
          <small>${esc(contract.resume_policy || 'manual recovery')}${contract.verification_cache_schema_sha256 ? ` · cache ${esc(shortHash(contract.verification_cache_schema_sha256))}` : ''}</small>
        </div>` : ''}
        ${projection.schema ? `<div>
          <label>Ledger recovery</label>
          <b>${esc(projection.status || 'missing')}</b>
          <small>${esc(projection.reusable_count ?? 0)} reusable · ${esc(projection.remaining_count ?? 0)} remaining · ${esc(projection.failed_count ?? 0)} failed · ${esc(projection.blocked_count ?? 0)} blocked${contract.execution_ledger_artifact_sha256 ? ` · ledger ${esc(shortHash(contract.execution_ledger_artifact_sha256))}` : ''}</small>
        </div>` : ''}
        ${resumePayload.schema_id ? `<div>
          <label>Resume API</label>
          <b>${esc(resumePayload.method || 'POST')}</b>
          <small>${esc(resumePayload.api || projection.resume_api || '')}${resumePayload.workload_report_sha256 ? ` · report ${esc(shortHash(resumePayload.workload_report_sha256))}` : ''}</small>
        </div>` : ''}
        ${canResume ? `<div>
          <label>Resume remaining</label>
          <button class="btn small primary" data-resume-job="${esc(resumeJobId)}">Resume</button>
          <small>${esc(projection.remaining_count ?? resumePayload.remaining_cell_ids?.length ?? 0)} remaining · ${esc(projection.reusable_count ?? resumePayload.reusable_cell_ids?.length ?? 0)} reusable</small>
        </div>` : ''}
        ${statusItems.length ? `<div class="audit-grid">${statusItems.map(([name, status]) => `<span class="audit-chip ${esc(status || 'missing')}">${esc(name)}: ${esc(status || 'missing')}</span>`).join('')}</div>` : ''}
        ${projection.schema ? `<div class="evidence-detail">
          ${(projection.reusable_cells || []).slice(0, 4).map(cell => `<span class="ok" title="${esc(cell.reason || '')}">reuse ${esc(cell.id || '-')}</span>`).join('')}
          ${(projection.remaining_cells || []).slice(0, 4).map(cell => `<span class="partial" title="${esc(cell.reason || '')}">todo ${esc(cell.id || '-')}</span>`).join('')}
          ${(projection.failed_cells || []).slice(0, 4).map(cell => `<span class="failed" title="${esc(cell.reason || '')}">fail ${esc(cell.id || '-')}</span>`).join('')}
          ${(projection.blocked_cells || []).slice(0, 4).map(cell => `<span class="missing" title="${esc(cell.reason || '')}">block ${esc(cell.id || '-')}</span>`).join('')}
          ${publicationVerification.next_gate ? `<span class="${esc(publicationVerification.next_cost_class || 'partial')}" title="${esc(publicationVerification.next_command || '')}">verify ${esc(publicationVerification.next_gate)}${publicationVerification.next_input_sha256 ? ` · ${esc(shortHash(publicationVerification.next_input_sha256))}` : ''}</span>` : ''}
        </div>` : ''}
        ${renderRecoveryWorkbench(projection, resumePayload)}
      </div>`;
  }

  function blockerItem(kind, status, label, detail, action) {
    return { kind, status: status || 'missing', label, detail: detail || '', action: action || '' };
  }

  function artifactLabel(artifact) {
    if (!artifact || typeof artifact !== 'object') return '';
    const bits = [];
    if (artifact.path) bits.push(artifact.path);
    if (artifact.exists === false) bits.push('missing');
    if (artifact.sha256) bits.push(shortHash(artifact.sha256));
    return bits.join(' · ');
  }

  function artifactLink(artifact, label) {
    const text = artifactLabel(artifact);
    if (!text) return '';
    if (!artifact.path) return `<span title="${esc(text)}">${esc(label)}</span>`;
    return `<a href="${API.experimentArtifactUrl(artifact.path)}" title="${esc(text)}" download>${esc(label)}</a>`;
  }

  function artifactSummaryLinks(artifacts) {
    const links = artifacts
      .map((artifact, idx) => artifactLink(artifact, `artifact ${idx + 1}`))
      .filter(Boolean)
      .slice(0, 2);
    return links.length ? links.join(' ') : '<span>no drill artifacts yet</span>';
  }

  function renderFaultDrillEvidence(faultDrills) {
    if (!faultDrills || !faultDrills.schema) return '';
    const results = Array.isArray(faultDrills.results) ? faultDrills.results : [];
    const planned = Array.isArray(faultDrills.drills) ? faultDrills.drills : [];
    const physical = results.filter(item => item.hardware_required);
    const software = results.filter(item => item.software_controlled);
    const blocked = results.filter(item => item.status && item.status !== 'ok');
    const procedureArtifacts = results
      .map(item => item.evidence?.procedure?.artifact)
      .filter(Boolean);
    const operatorArtifacts = results
      .map(item => item.evidence?.operator_evidence_artifact)
      .filter(Boolean);
    const saturationArtifacts = results
      .map(item => item.evidence?.saturation_evidence_artifact)
      .filter(Boolean);
    const saturationAttemptArtifacts = results
      .map(item => item.evidence?.saturation_attempt_artifact)
      .filter(Boolean);
    const status = faultDrills.status || (results.length ? (blocked.length ? 'blocked' : 'ok') : 'not_requested');
    const requested = faultDrills.requested || [];
    const detailItems = results.length ? results : planned;
    return `
      <div class="evidence-panel fault-drills ${esc(status)}">
        <div>
          <label>Fault drills</label>
          <b>${esc(status)}</b>
          <small>${esc(results.length || planned.length)} cell${Number(results.length || planned.length) === 1 ? '' : 's'} · requested ${esc(requested.length)}</small>
        </div>
        <div>
          <label>Physical proof</label>
          <b>${esc(physical.length)} physical / ${esc(software.length)} software</b>
          <small>${esc(faultDrills.blocking_reason || 'operator evidence required for physical drills')}</small>
        </div>
        <div>
          <label>Artifacts</label>
          <b>${esc(procedureArtifacts.length)} procedure / ${esc(operatorArtifacts.length)} operator / ${esc(saturationArtifacts.length)} saturation / ${esc(saturationAttemptArtifacts.length)} attempt</b>
          <small class="evidence-artifact-links">${artifactSummaryLinks(operatorArtifacts.concat(saturationArtifacts, saturationAttemptArtifacts, procedureArtifacts))}</small>
        </div>
        ${detailItems.length ? `<div class="evidence-detail">
          ${detailItems.slice(0, 8).map(item => {
            const errors = (item.errors || item.evidence?.validation_errors || []).join(', ');
            const procedure = artifactLabel(item.evidence?.procedure?.artifact);
            const operator = artifactLabel(item.evidence?.operator_evidence_artifact);
            const saturation = artifactLabel(item.evidence?.saturation_evidence_artifact);
            const saturationAttempt = artifactLabel(item.evidence?.saturation_attempt_artifact);
            const attempt = item.evidence?.saturation_attempt || {};
            const attemptErrors = Array.isArray(attempt.errors) ? attempt.errors.join(', ') : '';
            const attemptStatus = attempt.status ? `attempt ${attempt.status}` : '';
            const recordCommand = item.evidence?.record_operator_evidence_command || item.operator_evidence_command || '';
            const actuatorCommand = item.evidence?.record_actuator_evidence_command || item.actuator_evidence_command || '';
            const title = [errors, recordCommand ? `record ${recordCommand}` : '', actuatorCommand ? `actuator ${actuatorCommand}` : '', procedure ? `procedure ${procedure}` : '', operator ? `operator ${operator}` : '', saturation ? `saturation ${saturation}` : '', saturationAttempt ? `attempt ${saturationAttempt}` : '', attemptErrors ? `attempt errors ${attemptErrors}` : ''].filter(Boolean).join('\\n');
            const links = [
              artifactLink(item.evidence?.procedure?.artifact, 'proc'),
              artifactLink(item.evidence?.operator_evidence_artifact, 'oper'),
              artifactLink(item.evidence?.saturation_evidence_artifact, 'sat'),
              artifactLink(item.evidence?.saturation_attempt_artifact, 'attempt'),
            ].filter(Boolean).join(' ');
            return `<span class="${esc(item.status || 'planned')}" title="${esc(title)}">${esc(item.device || '-')}:${esc(item.drill || '-')} ${esc(item.status || 'planned')}${attemptStatus ? ` · ${esc(attemptStatus)}` : ''}${recordCommand ? ' · record cmd' : ''}${actuatorCommand ? ' · actuator cmd' : ''}${links ? ` <span class="evidence-artifact-links">${links}</span>` : ''}</span>`;
          }).join('')}
        </div>` : '<div class="evidence-detail"><span>no fault drills requested</span></div>'}
      </div>`;
  }

  function renderRunBlockers(report, meta) {
    const summary = report.summary || {};
    const audit = summary.evaluation_audit || {};
    const verdict = audit.verdict || {};
    const readiness = summary.publication_readiness_profile || {};
    const evidencePartition = summary.publication_evidence_partition || {};
    const remainingProof = summary.remaining_bench_proof || {};
    const blockers = [];
    const recoveryContract = meta.recovery?.recovered_workload_report?.recovery_contract || {};
    const recoveryProjection = recoveryContract.recovery_projection || {};
    const recoveryPlan = recoveryProjection.next_run_plan || recoveryContract.resume_payload?.next_run_plan || {};
    const schema = summary.schema_validation || report.schema_validation || {};
    if (schema.status && schema.status !== 'ok') {
      blockers.push(blockerItem('schema', schema.status, 'Schema validation', `${schema.error_count ?? schema.errors?.length ?? 0} schema issue(s)`, 'Fix schema/evidence drift before publication.'));
    }
    if (schema.publication_schema_status && !['ok', 'not_requested'].includes(schema.publication_schema_status)) {
      blockers.push(blockerItem(
        'publication_schema',
        schema.publication_schema_status,
        'Publication schema',
        `${schema.publication_schema_error_count ?? schema.publication_schema_errors?.length ?? 0} strict contract issue(s)`,
        'Fix strict publication schema failures before certifying this report.',
      ));
    }
    const serial = report.serial_availability || {};
    if (serial.status && serial.status !== 'ok') {
      const missing = serial.missing_expected_ports || [];
      blockers.push(blockerItem('serial', serial.status, 'Serial ports', missing.length ? missing.join(', ') : 'serial availability incomplete', 'Reconnect or remap all expected CH9344 ports.'));
    }
    const matrix = summary.matrix_completeness || {};
    if (matrix.status && matrix.status !== 'ok') {
      blockers.push(blockerItem('matrix', matrix.status, 'Matrix completeness', `${matrix.actual_expected_cells ?? 0}/${matrix.expected_cells ?? 0} cells`, 'Rerun missing or incomplete device/dataset/transport cells.'));
    }
    if (remainingProof.status && !['ok', 'not_requested'].includes(remainingProof.status)) {
      const next = remainingProof.next_hardware_group || {};
      blockers.push(blockerItem(
        'remaining_bench_proof',
        remainingProof.status,
        'Remaining bench proof',
        `${remainingProof.blocking_component_count ?? 0} group(s) · ${next.name || 'hardware proof pending'}`,
        next.next_command || remainingProof.policy || 'Run the next wall-clock ordered bench proof group.',
      ));
    }
    const recovery = meta.recovery || {};
    if (recovery.recovered && recovery.resume_supported === false) {
      blockers.push(blockerItem('recovery', 'partial', 'Recovered job', recovery.previous_status || 'interrupted', 'Resume support is not complete; inspect reusable and blocked cells.'));
    }
    if (recoveryPlan.status && !['complete', 'ok'].includes(recoveryPlan.status)) {
      const counts = [
        recoveryPlan.retry_cell_ids?.length ? `${recoveryPlan.retry_cell_ids.length} retry` : '',
        recoveryPlan.remaining_cell_ids?.length ? `${recoveryPlan.remaining_cell_ids.length} remaining` : '',
        recoveryPlan.blocked_cell_ids?.length ? `${recoveryPlan.blocked_cell_ids.length} blocked` : '',
      ].filter(Boolean).join(' · ');
      blockers.push(blockerItem(
        'recovery_next_run',
        recoveryPlan.status,
        'Recovery next run',
        counts || recoveryPlan.recommended_action || 'resume plan pending',
        recoveryPlan.resume_api ? `${recoveryPlan.recommended_action || 'resume_remaining_cells'} · ${recoveryPlan.resume_api}` : recoveryPlan.recommended_action || 'Inspect recovery workbench before rerun.',
      ));
    }
    const raw = verdict.raw_onchip;
    if (raw && raw !== 'ok' && raw !== 'not_requested') {
      blockers.push(blockerItem('raw', raw, 'Raw on-chip', 'raw/on-device attestation incomplete', 'Run raw float on-chip preprocessing and verify firmware attestation.'));
    }
    const rawAttestationRows = (summary.metrics || []).filter(row => row?.onchip_attestation && row.onchip_attestation.status !== 'ok');
    if (rawAttestationRows.length) {
      const first = rawAttestationRows[0].onchip_attestation || {};
      blockers.push(blockerItem(
        'raw_attestation',
        first.status || 'partial',
        'Raw attestation',
        `${rawAttestationRows.length} row${rawAttestationRows.length === 1 ? '' : 's'} · ${first.raw_wire_frame_type || first.raw_wire_payload_layout || 'attestation gap'}`,
        'Run true raw on-device pipeline and verify raw wire frame, payload layout, checksum, and firmware-side preprocessing evidence.',
      ));
    }
    const readinessBlockers = Array.isArray(readiness.blocking_gates) ? readiness.blocking_gates : [];
    const blockingSummary = readiness.blocking_summary || {};
    const verificationQueue = Array.isArray(blockingSummary.verification_queue) ? blockingSummary.verification_queue : [];
    const summaryTop = Array.isArray(blockingSummary.top) ? blockingSummary.top : [];
    const summarizedBlockers = verificationQueue.length ? verificationQueue : summaryTop.length ? summaryTop : readinessBlockers;
    if (summarizedBlockers.length) {
      summarizedBlockers.slice(0, 8).forEach(gate => {
        const hint = gate.verification_hint || {};
        const hintMode = hint.verification_cost_class
          ? ` · ${hint.verification_cost_class}${hint.verification_hardware_required ? ' · hardware' : ''}`
          : '';
        const hintInput = hint.verification_input_sha256 ? ` · input ${String(hint.verification_input_sha256).slice(0, 12)}` : '';
        const hintAction = hint.verification_command
          ? `${hint.verification_command}${hint.verification_cache_key ? ` · cache ${hint.verification_cache_key}` : ''}${hintMode}${hintInput}`
          : [gate.next_command, gate.next_actuator_command].filter(Boolean).join(' | ') || 'Collect the missing gold-profile evidence for this gate.';
        blockers.push(blockerItem(
          gate.gate || gate.name,
          gate.status,
          gate.gate || gate.name,
          gate.detail || gate.reason || gate.why || gate.source || '',
          hintAction,
        ));
      });
    } else {
      (audit.remaining_gaps || []).slice(0, 6).forEach(gap => {
        blockers.push(blockerItem(gap.name, gap.status, gap.name, gap.why || '', 'Collect the missing publication evidence for this gate.'));
      });
    }
    const seen = new Set();
    const unique = blockers.filter(item => {
      const key = `${item.kind}:${item.label}`;
      if (seen.has(key)) return false;
      seen.add(key);
      return true;
    });
    const ready = readiness.publication_ready || verdict.publication_ready || summary.publication_ready || summary.status || meta.state || 'unknown';
    const nextVerification = blockingSummary.next_verification || {};
    const nextHint = nextVerification.verification_hint || {};
    const recoveryNextAction = recoveryPlan.status && !['complete', 'ok'].includes(recoveryPlan.status)
      ? `${recoveryPlan.recommended_action || 'resume_remaining_cells'}${recoveryPlan.resume_api ? ` · ${recoveryPlan.resume_api}` : ''}`
      : '';
    const nextAction = recoveryNextAction || (nextHint.verification_command
      ? `${nextHint.verification_command}${nextHint.verification_cost_class ? ` · ${nextHint.verification_cost_class}` : ''}${nextHint.verification_input_sha256 ? ` · input ${String(nextHint.verification_input_sha256).slice(0, 12)}` : ''}`
      : unique[0]?.action || (ready === 'ok' ? 'Publication evidence is complete for this report.' : 'Run the next missing bench cell or inspect the evaluation audit.'));
    const blockerCount = readiness.blocking_gate_count ?? verdict.blocking_gaps ?? unique.length;
    const byStatus = blockingSummary.by_status || {};
    const statusSummary = Object.entries(byStatus)
      .filter(([, count]) => Number(count) > 0)
      .map(([status, count]) => `${status}:${count}`)
      .join(' · ');
    return `
      <div class="evidence-panel run-blockers ${esc(ready)}">
        <div>
          <label>Run verdict</label>
          <b>${esc(ready)}</b>
          <small>${esc(readiness.profile ? `${readiness.profile} profile · ${nextAction}` : nextAction)}</small>
        </div>
        <div>
          <label>Blockers</label>
          <b>${esc(unique.length)}</b>
          <small>${esc(statusSummary || `${blockerCount} gold gate${Number(blockerCount) === 1 ? '' : 's'}`)}</small>
        </div>
        ${evidencePartition.schema ? `<div>
          <label>Evidence split</label>
          <b>${esc(evidencePartition.certifying_count ?? 0)} certifying / ${esc(evidencePartition.partial_count ?? 0)} partial</b>
          <small>${esc(evidencePartition.next_partial_gate ? `next ${evidencePartition.next_partial_gate}` : evidencePartition.policy || 'publication partition')}</small>
        </div>` : ''}
        ${unique.length ? `<div class="evidence-detail">${unique.slice(0, 8).map(item => `<span class="${esc(item.status)}" title="${esc(item.action)}">${esc(item.label)}: ${esc(item.status)}${item.detail ? ` · ${esc(item.detail)}` : ''}</span>`).join('')}</div>` : '<div class="evidence-detail"><span>no blocking publication gaps reported</span></div>'}
      </div>`;
  }

  function renderRemainingBenchProof(audit) {
    if (!audit || audit.schema !== 'esp32-paper-remaining-bench-proof-audit.v1') return '';
    const components = Array.isArray(audit.components) ? audit.components : [];
    const blockers = Array.isArray(audit.blocking_components) ? audit.blocking_components : [];
    const next = audit.next_hardware_group || {};
    const remainingCells = blockers.reduce((total, item) => total + Number(item.remaining_cells || 0), 0);
    const componentLabel = item => {
      const cells = `${item.certifying_cells ?? 0}/${item.required_cells ?? 0}`;
      const resources = [
        item.hardware_required ? 'hardware' : '',
        item.power_required ? 'power' : '',
        item.serial_required ? 'serial' : '',
      ].filter(Boolean).join('+');
      return `${item.label || item.name}: ${item.status} · ${cells}${resources ? ` · ${resources}` : ''}`;
    };
    const cellExampleLabel = cell => [
      cell.device,
      cell.drill ? `drill ${cell.drill}` : '',
      cell.dataset,
      cell.transport,
      cell.model,
      cell.requested_runs ? `runs ${cell.requested_runs}` : '',
      cell.reason,
    ].filter(Boolean).join(' / ');
    const countList = counts => Object.entries(counts || {})
      .filter(([, value]) => Number(value) > 0)
      .slice(0, 6)
      .map(([key, value]) => `${key}:${value}`)
      .join(' ');
    const batchSummaryLabel = summary => {
      if (!summary || summary.schema !== 'esp32-paper-remaining-bench-batch-summary.v1') return '';
      const devices = countList(summary.by_device);
      const reasons = countList(summary.by_reason);
      const batches = Array.isArray(summary.device_batches) ? summary.device_batches.slice(0, 3).map(batch => [
        batch.device,
        batch.dataset,
        batch.transport,
        batch.drill ? `drill ${batch.drill}` : '',
        `${batch.count} cells`,
      ].filter(Boolean).join('/')).join(' · ') : '';
      return [`batch ${summary.total_cells ?? 0}`, devices ? `devices ${devices}` : '', reasons ? `reasons ${reasons}` : '', batches].filter(Boolean).join(' · ');
    };
    return `
      <div class="evidence-panel remaining-bench-proof ${esc(audit.status || 'missing')}">
        <div>
          <label>Remaining bench proof</label>
          <b>${esc(audit.status || 'missing')}</b>
          <small>${esc(audit.plan_sha256 ? `plan ${shortHash(audit.plan_sha256)}` : 'no plan hash')} · ${esc(audit.expected_matrix_cells ?? 0)} matrix cells</small>
        </div>
        <div>
          <label>Next hardware group</label>
          <b>${esc(next.name || 'none')}</b>
          <small>${esc([next.next_command, next.next_actuator_command].filter(Boolean).join(' | ') || audit.policy || 'all requested groups complete')}</small>
        </div>
        <div>
          <label>Remaining resources</label>
          <b>${esc(remainingCells)} cells</b>
          <small>${esc(audit.hardware_required_remaining_count ?? 0)} hardware · ${esc(audit.power_required_remaining_count ?? 0)} power · ${esc(audit.serial_required_remaining_count ?? 0)} serial</small>
        </div>
        <div class="evidence-detail">
          ${(blockers.length ? blockers : components).slice(0, 8).map(item => {
            const examples = Array.isArray(item.remaining_examples) ? item.remaining_examples : [];
            const batchSummary = batchSummaryLabel(item.remaining_batch_summary);
            const exampleText = examples.slice(0, 4).map(cellExampleLabel).filter(Boolean).join('\\n');
            const exampleCommands = examples.slice(0, 2).map(cell => cell.suggested_command).filter(Boolean).join('\\n');
            const exampleActuatorCommands = examples.slice(0, 2).map(cell => cell.suggested_actuator_command).filter(Boolean).join('\\n');
            const title = [item.next_command, item.next_actuator_command, exampleCommands, exampleActuatorCommands, batchSummary, item.source, item.wall_clock_rationale, exampleText].filter(Boolean).join('\\n');
            const suffix = examples.length ? ` · e.g. ${cellExampleLabel(examples[0])}` : '';
            return `<span class="${esc(item.status || 'missing')}" title="${esc(title)}">${esc(componentLabel(item))}${batchSummary ? `<small>${esc(` · ${batchSummary}`)}</small>` : ''}${suffix ? `<small>${esc(suffix)}</small>` : ''}</span>`;
          }).join('')}
        </div>
      </div>`;
  }

  function renderBenchExecutionGroups(plan) {
    const groups = Array.isArray(plan.execution_groups) ? plan.execution_groups : [];
    if (!groups.length) return '';
    const sorted = groups.slice().sort((a, b) => Number(a.order || 0) - Number(b.order || 0));
    const blocked = sorted.filter(group => group.status && group.status !== 'ready');
    const powerGroups = sorted.filter(group => group.power_required);
    const serialGroups = sorted.filter(group => group.serial_required);
    const next = sorted.find(group => group.status === 'ready') || sorted[0] || {};
    const groupLabel = group => {
      const resources = [
        group.hardware_required ? 'hardware' : 'host',
        group.power_required ? 'power' : '',
        group.serial_required ? 'serial' : '',
      ].filter(Boolean).join('+');
      const cells = Number.isFinite(Number(group.cell_count)) ? ` · ${group.cell_count} cells` : '';
      return `${group.name || group.stage || 'group'}: ${group.status || 'unknown'} · ${resources}${cells}`;
    };
    const commandFor = group => group.command || (Array.isArray(group.commands) ? group.commands[0] : '');
    return `
      <div class="evidence-panel bench-execution-groups ${esc(blocked.length ? 'partial' : 'ok')}">
        <div>
          <label>Bench execution groups</label>
          <b>${esc(next.name || 'none')}</b>
          <small>${esc(next.saves_wall_clock_by || plan.wall_clock_policy || 'wall-clock ordered verification')}</small>
        </div>
        <div>
          <label>Resources</label>
          <b>${esc(powerGroups.length)} power / ${esc(serialGroups.length)} serial</b>
          <small>${esc(blocked.length)} blocked · ${esc(plan.expected_matrix_cells ?? 0)} matrix cells</small>
        </div>
        <div>
          <label>Next command</label>
          <b>${esc(next.stage || next.name || '-')}</b>
          <small>${esc(commandFor(next) || next.parallelism || 'see execution group details')}</small>
        </div>
        <div class="evidence-detail bench-groups-detail">
          ${sorted.slice(0, 8).map(group => {
            const blockers = Array.isArray(group.blocked_by) ? group.blocked_by.join(', ') : '';
            const commands = Array.isArray(group.commands) ? group.commands.join('\\n') : group.command || '';
            const title = [group.saves_wall_clock_by, blockers ? `blocked by ${blockers}` : '', commands].filter(Boolean).join('\\n');
            return `<span class="${esc(group.status || 'unknown')}" title="${esc(title)}">${esc(groupLabel(group))}</span>`;
          }).join('')}
        </div>
      </div>`;
  }

  function renderSerialPreflight(preflight) {
    const entries = Object.entries(preflight || {});
    if (!entries.length) return '';
    return `
      <div class="evidence-panel serial-preflight">
        <div>
          <label>Serial preflight</label>
          <b>${esc(entries.every(([, item]) => item.status === 'ok') ? 'ok' : 'blocked')}</b>
          <small>${esc(entries.length)} selected device${entries.length === 1 ? '' : 's'}</small>
        </div>
        <div class="evidence-detail">
          ${entries.map(([name, item]) => {
            const owner = item.serial_owner?.owner || (item.console_open ? 'console' : 'free');
            return `<span title="${esc(item.serial_port || '')}">${esc(name)}: ${esc(item.status || '-')}/${esc(owner)}</span>`;
          }).join('')}
        </div>
      </div>`;
  }

  function renderSerialAvailability(availability) {
    if (!availability || !availability.status) return '';
    const missing = availability.missing_expected_ports || [];
    const extra = availability.ch9344_extra_ports || [];
    const expected = availability.expected_ports || [];
    const available = availability.ch9344_available_ports || availability.available_ports || [];
    return `
      <div class="evidence-panel ${esc(availability.status)}">
        <div>
          <label>Serial availability</label>
          <b>${esc(availability.status)}</b>
          <small>${esc(expected.length)} expected · ${esc(available.length)} CH9344 present</small>
        </div>
        <div>
          <label>Missing</label>
          <b>${esc(missing.length)}</b>
          <small>${esc(extra.length)} extra CH9344 port${extra.length === 1 ? '' : 's'}</small>
        </div>
        <div class="evidence-detail">
          ${(missing.length ? missing : ['all expected serial ports present']).map(p => `<span>${esc(p)}</span>`).join('')}
          ${extra.slice(0, 4).map(p => `<span>extra ${esc(p)}</span>`).join('')}
        </div>
      </div>`;
  }

  function renderMatrixCompleteness(matrix) {
    if (!matrix || !matrix.status) return '';
    const missing = matrix.missing || [];
    const incomplete = matrix.incomplete_runs || [];
    const unexpected = matrix.unexpected || [];
    const gaps = missing.length + incomplete.length;
    const details = []
      .concat(missing.slice(0, 4).map(c => `missing ${c.kind} ${c.device}${c.dataset ? ' ' + c.dataset : ''}${c.transport ? '/' + c.transport : ''}`))
      .concat(incomplete.slice(0, 4).map(c => `incomplete ${c.device} ${c.dataset || c.kind}${c.transport ? '/' + c.transport : ''}: ${c.successful}/${c.requested}`));
    return `
      <div class="evidence-panel ${esc(matrix.status)}">
        <div>
          <label>Matrix completeness</label>
          <b>${esc(matrix.status)}</b>
          <small>${esc(matrix.actual_expected_cells ?? 0)}/${esc(matrix.expected_cells ?? 0)} cells · ${esc(matrix.actual_rows ?? 0)} rows · study runs ${esc(matrix.requested_runs_per_study_cell ?? '-')}</small>
        </div>
        <div>
          <label>Evidence gaps</label>
          <b>${esc(gaps)}</b>
          <small>${esc(unexpected.length)} unexpected row${unexpected.length === 1 ? '' : 's'}</small>
        </div>
        ${details.length ? `<div class="evidence-detail">${details.map(d => `<span>${esc(d)}</span>`).join('')}</div>` : '<div class="evidence-detail"><span>all requested cells accounted for</span></div>'}
      </div>`;
  }

  function renderCertificationVerdict(verdict) {
    if (!verdict || !verdict.publication_ready) return '';
    const gapStatus = Number(verdict.blocking_gaps || 0) === 0 ? 'ok' : 'partial';
    const items = [
      ['Publication', verdict.publication_ready, verdict.publication_ready],
      ['Serial', verdict.serial_transport, verdict.serial_transport],
      ['Raw on-chip', verdict.raw_onchip, verdict.raw_onchip],
      ['Matrix', verdict.matrix, verdict.matrix],
      ['Gaps', verdict.blocking_gaps ?? '-', gapStatus],
    ];
    return `
      <div class="audit-grid verdict-grid">
        ${items.map(([name, value, status]) => `<span class="audit-chip ${esc(status)}">${esc(name)}: ${esc(value)}</span>`).join('')}
      </div>`;
  }

  function renderAudit(audit) {
    const checks = audit.paper_metrics_checked || [];
    if (!checks.length) return '';
    const gaps = audit.remaining_gaps || [];
    return `
      <h3 class="section-title">Evaluation audit</h3>
      <div class="audit-grid">
        ${checks.map(c => `<span class="audit-chip ${esc(c.status)}" title="${esc(c.why || '')}">${esc(c.name)}: ${esc(c.status)}</span>`).join('')}
      </div>
      ${gaps.length ? `<div class="cert-gaps">
        <b>Remaining certification gaps</b>
        ${gaps.map(g => `<div><span class="audit-chip ${esc(g.status)}">${esc(g.status)}</span> ${esc(g.name)}<small>${esc(g.why || '')}</small></div>`).join('')}
      </div>` : ''}`;
  }

  function renderPipelineComparisonProvenance(summary) {
    if (!summary) return '';
    const artifact = summary.artifact || {};
    const reports = summary.reports || [];
    const devices = new Set((summary.comparisons || []).map(r => r.device).filter(Boolean));
    const hash = artifact.sha256 ? shortHash(artifact.sha256) : 'missing';
    const artifactDownload = artifact.immutable_file || artifact.file;
    const indexHash = artifact.index_sha256 ? shortHash(artifact.index_sha256) : 'missing';
    const deviceProfiles = summary.device_profiles || {};
    const deviceHash = deviceProfiles.manifest_sha256 ? shortHash(deviceProfiles.manifest_sha256) : 'missing';
    const metricCatalog = summary.metric_catalog || {};
    const metricHash = metricCatalog.manifest_sha256 ? shortHash(metricCatalog.manifest_sha256) : 'missing';
    const requirementTrace = summary.requirement_trace || {};
    const requirementHash = requirementTrace.manifest_sha256 ? shortHash(requirementTrace.manifest_sha256) : 'missing';
    const reportNames = reports.map(r => `${r.name || r.job_id || 'job'}:${r.data_pipeline || '-'}`).join(' · ');
    const sourceHashes = reports
      .map(r => r.workload_report_sha256 ? `${r.data_pipeline || r.job_id || 'report'} ${shortHash(r.workload_report_sha256)}` : '')
      .filter(Boolean)
      .join(' · ');
    return `
      <div class="evidence-panel ${esc(summary.status || 'missing')}">
        <div>
          <label>Comparison evidence</label>
          <b>${esc(summary.status || 'missing')}</b>
          <small>${esc(summary.comparison_count || 0)} paired row${Number(summary.comparison_count || 0) === 1 ? '' : 's'} · ${esc(devices.size)} device${devices.size === 1 ? '' : 's'}</small>
        </div>
        <div>
          <label>Artifact</label>
          <b title="${esc(artifact.sha256 || '')}">${esc(hash)}</b>
          <small>${esc(artifact.file || 'not persisted')}${artifact.size_bytes ? ` · ${esc(artifact.size_bytes)} B` : ''}</small>
        </div>
        <div class="evidence-detail">
          <span title="${esc(reportNames)}">${esc(summary.selection_policy?.dedupe || 'latest publication-ready host/raw jobs')}</span>
          <span title="${esc(deviceProfiles.manifest_sha256 || '')}">devices ${esc(deviceHash)}</span>
          <span title="${esc(metricCatalog.manifest_sha256 || '')}">metrics ${esc(metricHash)}</span>
          <span title="${esc(requirementTrace.manifest_sha256 || '')}">reqs ${esc(requirementHash)}</span>
          ${sourceHashes ? `<span title="${esc(sourceHashes)}">sources ${esc(reports.length)}</span>` : ''}
          ${artifact.index_file ? `<a class="btn small ghost" title="${esc(artifact.index_sha256 || '')}" href="${API.experimentArtifactUrl(artifact.index_file)}" download>Index ${esc(indexHash)}</a>` : ''}
          ${artifactDownload ? `<a class="btn small ghost" href="${API.experimentArtifactUrl(artifactDownload)}" download>Artifact JSON</a>` : ''}
        </div>
      </div>`;
  }

  function renderComparisonDiagnostics(rows, title) {
    if (!rows.length) return '';
    const nearMissCount = rows.reduce((sum, row) => sum + (row.near_misses || []).length, 0);
    return `
      <div class="evidence-panel warn">
        <b>${esc(title)}</b>
        <small>${esc(rows.length)} blocked exact key${rows.length === 1 ? '' : 's'}${nearMissCount ? ` · ${esc(nearMissCount)} near miss${nearMissCount === 1 ? '' : 'es'}` : ''}</small>
        <div class="comparison-diagnostics">
          ${rows.slice(0, 6).map(row => {
            const key = row.pairing_key || {};
            const reasons = (row.blocking_reasons || []).join(', ') || 'blocked';
            const near = row.near_misses || [];
            return `<div class="comparison-diagnostic">
              <span><b>${esc(key.device || '-')}</b> ${esc(key.dataset || '-')} ${esc(key.model || '-')} · ${esc(reasons)}</span>
              ${near.slice(0, 2).map(match => {
                const fields = (match.incompatible_identity_fields || []).map(diff => diff.field).join(', ') || 'identity';
                const blockers = (match.blocking_reasons || []).join(', ');
                const leftFile = match.left?.file || '';
                const rightFile = match.right?.file || '';
                return `<small title="${esc([leftFile, rightFile, blockers].filter(Boolean).join('\\n'))}">near miss: ${esc(fields)}${blockers ? ` · ${esc(blockers)}` : ''}</small>`;
              }).join('')}
            </div>`;
          }).join('')}
        </div>
      </div>`;
  }

  function renderPipelineComparisons(rows, summary = null, diagnostics = []) {
    const diagnosticPanel = renderComparisonDiagnostics(diagnostics, 'Host/raw pairing diagnostics');
    if (!rows.length) return `
      <h3 class="section-title">Host stream vs raw on-chip</h3>
      <p class="muted">No matched host/raw pipeline pairs in this recording yet.</p>
      ${diagnosticPanel}`;
    return `
      <h3 class="section-title">Host stream vs raw on-chip</h3>
      ${renderPipelineComparisonProvenance(summary)}
      ${diagnosticPanel}
      <div class="table-scroll"><table class="matrix-table compact">
        <thead><tr>
          <th>Device</th><th>Dataset</th><th>Model</th><th>Runs</th>
          <th>Host</th><th>Raw</th><th>Acc delta</th><th>Train speed ratio</th><th>Latency ratio</th>
          <th>Train energy delta</th><th>Infer energy delta</th><th>B/sample ratio</th><th>UART util ratio</th>
        </tr></thead>
        <tbody>${rows.map(r => {
          const d = r.deltas || {};
          return `<tr>
            <td>${esc(r.device)}</td><td>${esc(r.dataset || '-')}</td><td>${esc(r.model || '-')}</td><td>${esc(r.runs || '-')}</td>
            <td>${esc([r.host_transport, r.host_encoding].filter(Boolean).join('/') || '-')}</td>
            <td>${esc([r.raw_transport, r.raw_encoding].filter(Boolean).join('/') || '-')}</td>
            <td>${fmtNum(d.accuracy, 4)}</td><td>${fmtNum(d.train_sps_ratio, 3)}</td><td>${fmtNum(d.test_latency_ratio, 3)}</td>
            <td>${fmtNum(d.train_energy_uj_per_sample, 2)}</td><td>${fmtNum(d.infer_energy_uj_per_sample, 2)}</td>
            <td>${fmtNum(d.bytes_per_sample_ratio, 3)}</td><td>${fmtNum(d.uart_utilization_ratio, 3)}</td>
          </tr>`;
        }).join('')}</tbody>
      </table></div>`;
  }

  function renderMcuTransportComparisons(rows, diagnostics = []) {
    const diagnosticPanel = renderComparisonDiagnostics(diagnostics, 'Python/Rust transport pairing diagnostics');
    if (!rows.length) return `
      <h3 class="section-title">Python vs Rust MCU backend</h3>
      <p class="muted">No matched Python/Rust MCU backend pairs in this recording yet.</p>
      ${diagnosticPanel}`;
    return `
      <h3 class="section-title">Python vs Rust MCU backend</h3>
      ${diagnosticPanel}
      <div class="table-scroll"><table class="matrix-table compact">
        <thead><tr>
          <th>Device</th><th>Dataset</th><th>Model</th><th>Pipeline</th><th>Transport</th><th>Runs</th>
          <th>Acc delta</th><th>Train speed ratio</th><th>Latency ratio</th><th>UART bps ratio</th>
          <th>UART util ratio</th><th>ACK Δ</th><th>SYNC Δ</th><th>Write Δ</th><th>Backoff Δ</th><th>Train energy Δ</th>
        </tr></thead>
        <tbody>${rows.map(r => {
          const d = r.deltas || {};
          return `<tr>
            <td>${esc(r.device)}</td><td>${esc(r.dataset || '-')}</td><td>${esc(r.model || '-')}</td>
            <td>${esc(r.data_pipeline || '-')}</td><td>${esc([r.transport, r.encoding].filter(Boolean).join('/') || '-')}</td><td>${esc(r.runs || '-')}</td>
            <td>${fmtNum(d.accuracy, 4)}</td><td>${fmtNum(d.train_sps_ratio, 3)}</td><td>${fmtNum(d.test_latency_ratio, 3)}</td>
            <td>${fmtNum(d.effective_uart_bps_ratio, 3)}</td><td>${fmtNum(d.host_uart_utilization_ratio, 3)}</td>
            <td>${fmtNum(d.ack_timeout_delta, 0)}</td><td>${fmtNum(d.sync_timeout_delta, 0)}</td><td>${fmtNum(d.write_timeout_delta, 0)}</td>
            <td>${fmtNum(d.backoff_delta, 0)}</td><td>${fmtNum(d.train_energy_uj_per_sample, 2)}</td>
          </tr>`;
        }).join('')}</tbody>
      </table></div>`;
  }

  function renderEvidenceMatrixSummary(evidence) {
    if (!evidence || !evidence.status) return '';
    const items = [
      ['Matrix', evidence.matrix_status],
      ['Runs', evidence.repetition_status],
      ['Serial', evidence.serial_status],
      ['Transport', evidence.transport_status],
      ['Power', evidence.power_status],
      ['Resource', evidence.resource_status],
      ['Raw on-chip', evidence.raw_onchip_status],
      ['Schema', evidence.schema_status],
      ['ABI', evidence.transport_abi_status],
      ['Devices', evidence.device_profile_status],
      ['Metrics', evidence.metric_catalog_status],
      ['Reqs', evidence.requirement_trace_status],
      ['Firmware', evidence.firmware_contract_status],
      ['Model runtime', evidence.model_runtime_contract_status],
      ['Zero overhead', evidence.zero_overhead_abi_status],
    ];
    const abiMeta = evidence.transport_abi_id
      ? `Transport ABI ${evidence.transport_abi_id}${evidence.transport_abi_manifest_sha256 ? ' · ' + shortHash(evidence.transport_abi_manifest_sha256) : ''}${Number(evidence.transport_abi_error_count || 0) ? ' · ' + evidence.transport_abi_error_count + ' errors' : ''}`
      : 'Transport ABI evidence missing';
    const zeroMeta = evidence.zero_overhead_abi_status
      ? `Zero-overhead ABI ${evidence.zero_overhead_abi_status} · checked=${evidence.zero_overhead_abi_checked_file_count ?? 0} · public=${evidence.zero_overhead_abi_public_abi_file_count ?? 0} · hot=${evidence.zero_overhead_abi_hot_path_file_count ?? 0} · forbidden=${evidence.zero_overhead_abi_forbidden_pattern_count ?? 0}`
      : 'Zero-overhead ABI evidence missing';
    const abiFlag = (label, value) => `${label}=${value === true ? 'yes' : value === false ? 'no' : 'n/a'}`;
    const modelMeta = evidence.model_runtime_contract_status
      ? [
          `Model runtime ${evidence.model_runtime_contract_status} · models=${evidence.model_runtime_model_count ?? 0} · packed=${evidence.model_runtime_accepts_packed_bits_count ?? 0}`,
          abiFlag('c_abi', evidence.model_runtime_c_model_abi),
          abiFlag('context', evidence.model_runtime_explicit_runtime_context),
          abiFlag('arena', evidence.model_runtime_static_arena_admission),
          abiFlag('config_ext', evidence.model_runtime_generic_model_config_extension_contract),
          abiFlag('raw_zero_copy', evidence.model_runtime_raw_batch_zero_copy_contract),
          abiFlag('no_heap_hot', evidence.model_runtime_hot_path_no_heap_contract),
        ].join(' · ')
      : 'Model runtime evidence missing';
    return `
      <div class="evidence-panel ${esc(evidence.status)}">
        <div>
          <label>Evidence matrix</label>
          <b>${esc(evidence.status)}</b>
          <small title="${esc(`${abiMeta}\n${zeroMeta}\n${modelMeta}`)}">${esc(evidence.rows ?? 0)} comparable row${Number(evidence.rows || 0) === 1 ? '' : 's'} · ABI ${esc(evidence.transport_abi_status || 'missing')} · model ${esc(evidence.model_runtime_contract_status || 'missing')} · zero ${esc(evidence.zero_overhead_abi_status || 'missing')}</small>
        </div>
        <div class="audit-grid">
          ${items.map(([name, status]) => `<span class="audit-chip ${esc(status || 'missing')}">${esc(name)}: ${esc(status || 'missing')}</span>`).join('')}
        </div>
      </div>`;
  }

  function firmwareFreshnessByDevice(report) {
    const out = new Map();
    const devices = report?.devices || {};
    Object.entries(devices).forEach(([device, node]) => {
      const cache = node?.build_cache || {};
      const summary = report?.verification_cache?.devices?.[device] || {};
      const freshness = cache.artifact_freshness || {};
      out.set(device, {
        status: summary.artifact_freshness_status || cache.artifact_freshness_status || freshness.status || 'missing',
        cache_status: summary.status || cache.status || 'missing',
        input_sha256: summary.input_sha256 || cache.input_sha256,
        firmware_source_sha256: summary.firmware_source_sha256 || cache.firmware_source?.sha256,
        firmware_source_file_count: summary.firmware_source_file_count ?? cache.firmware_source?.file_count,
        no_build_requested: summary.no_build_requested ?? cache.no_build_requested,
        build_skipped: summary.build_skipped ?? cache.build_skipped,
        build_skip_reason: summary.build_skip_reason || cache.build_skip_reason,
        reason: freshness.reason,
        evidence_path: freshness.evidence_path || node?.build_evidence?.path,
      });
    });
    return out;
  }

  function renderBuildCacheSummary(report) {
    const entries = Array.from(firmwareFreshnessByDevice(report).entries());
    if (!entries.length) return '';
    const counts = entries.reduce((acc, [, item]) => {
      const key = item.status || 'missing';
      acc[key] = (acc[key] || 0) + 1;
      return acc;
    }, {});
    const ok = counts.source_matched || 0;
    const skipped = entries.filter(([, item]) => item.build_skipped).length;
    const total = entries.length;
    const panelStatus = ok === total ? 'ok' : ok ? 'partial' : 'missing';
    const sourceHash = report?.firmware_source?.sha256;
    const sourceFiles = report?.firmware_source?.file_count;
    const cacheSchemaHash = report?.verification_cache?.schema_record?.sha256;
    return `
      <div class="evidence-panel ${esc(panelStatus)}">
        <div>
          <label>Firmware build evidence</label>
          <b>${esc(ok)}/${esc(total)} source-matched</b>
          <small>${sourceHash ? `source ${esc(shortHash(sourceHash))}` : 'source hash missing'}${sourceFiles != null ? ` · ${esc(sourceFiles)} files` : ''}${cacheSchemaHash ? ` · cache ${esc(shortHash(cacheSchemaHash))}` : ''} · skipped ${esc(skipped)}/${esc(total)}</small>
        </div>
        <div class="evidence-detail">
          ${entries.map(([device, item]) => `<span title="${esc([
            item.evidence_path ? `evidence=${item.evidence_path}` : '',
            item.input_sha256 ? `input=${item.input_sha256}` : '',
            item.firmware_source_sha256 ? `source=${item.firmware_source_sha256}` : '',
            item.build_skipped ? `build_skipped=${item.build_skip_reason || 'true'}` : '',
            item.reason || '',
          ].filter(Boolean).join('\\n'))}">${esc(device)}: ${esc(item.status || 'missing')}</span>`).join('')}
        </div>
      </div>`;
  }

  function matrixDisplayRows(metricRows, evidence) {
    const cells = Array.isArray(evidence?.cells) ? evidence.cells : [];
    if (!cells.length) return metricRows || [];
    const metricByKey = new Map((metricRows || []).map(row => [matrixRowKey(row), row]));
    return cells.map(cell => {
      const base = metricByKey.get(matrixRowKey(cell)) || {};
      const serial = cell.serial || {};
      const perf = cell.performance || {};
      const power = cell.power || {};
      const resource = cell.resource || {};
      const environment = cell.environment || {};
      const runs = cell.runs || {};
      const transportHealth = {
        ...(base.transport_health || {}),
        perfect_serial: base.transport_health?.perfect_serial || {
          status: serial.status,
          blocking_counters: serial.blocking_counters || [],
          source: serial.source,
        },
        protocol_stats_source: base.transport_health?.protocol_stats_source || serial.source,
        stats_version: base.transport_health?.stats_version ?? serial.stats_version,
        effective_uart_bps: base.transport_health?.effective_uart_bps ?? serial.effective_uart_bps,
        theoretical_uart_bps: base.transport_health?.theoretical_uart_bps ?? serial.theoretical_uart_bps,
        uart_utilization: base.transport_health?.uart_utilization ?? serial.uart_utilization,
        uart_gap_ratio: base.transport_health?.uart_gap_ratio ?? serial.uart_gap_ratio,
        uart_gap_bps: base.transport_health?.uart_gap_bps ?? serial.uart_gap_bps,
        protocol_payload_efficiency: base.transport_health?.protocol_payload_efficiency ?? serial.protocol_payload_efficiency,
        effective_payload_bps: base.transport_health?.effective_payload_bps ?? serial.effective_payload_bps,
        theoretical_payload_bps: base.transport_health?.theoretical_payload_bps ?? serial.theoretical_payload_bps,
        payload_bps_gap: base.transport_health?.payload_bps_gap ?? serial.payload_bps_gap,
        payload_bps_gap_ratio: base.transport_health?.payload_bps_gap_ratio ?? serial.payload_bps_gap_ratio,
        transport_optimality: base.transport_health?.transport_optimality ?? serial.transport_optimality,
        theoretical_limit_assumption: base.transport_health?.theoretical_limit_assumption ?? serial.theoretical_limit_assumption,
        theoretical_limit_source: base.transport_health?.theoretical_limit_source ?? serial.theoretical_limit_source,
        theoretical_uart_bps_formula: base.transport_health?.theoretical_uart_bps_formula ?? serial.theoretical_uart_bps_formula,
        uart_gap_bps_formula: base.transport_health?.uart_gap_bps_formula ?? serial.uart_gap_bps_formula,
        uart_gap_ratio_formula: base.transport_health?.uart_gap_ratio_formula ?? serial.uart_gap_ratio_formula,
        protocol_overhead_source: base.transport_health?.protocol_overhead_source ?? serial.protocol_overhead_source,
        protocol_payload_efficiency_formula: base.transport_health?.protocol_payload_efficiency_formula ?? serial.protocol_payload_efficiency_formula,
        protocol_payload_efficiency_source: base.transport_health?.protocol_payload_efficiency_source ?? serial.protocol_payload_efficiency_source,
        frame_accounting: base.transport_health?.frame_accounting ?? serial.frame_accounting,
        theoretical_payload_bps_formula: base.transport_health?.theoretical_payload_bps_formula ?? serial.theoretical_payload_bps_formula,
        payload_bps_gap_formula: base.transport_health?.payload_bps_gap_formula ?? serial.payload_bps_gap_formula,
        payload_bps_gap_ratio_formula: base.transport_health?.payload_bps_gap_ratio_formula ?? serial.payload_bps_gap_ratio_formula,
        host_tx_bytes: base.transport_health?.host_tx_bytes ?? serial.host_tx_bytes,
        host_write_elapsed_s: base.transport_health?.host_write_elapsed_s ?? serial.host_write_elapsed_s,
        host_write_calls: base.transport_health?.host_write_calls ?? serial.host_write_calls,
        host_write_latency_ms: base.transport_health?.host_write_latency_ms ?? serial.host_write_latency_ms,
        host_read_latency_ms: base.transport_health?.host_read_latency_ms ?? serial.host_read_latency_ms,
        ack_latency_ms: base.transport_health?.ack_latency_ms ?? serial.ack_latency_ms,
        done_latency_ms: base.transport_health?.done_latency_ms ?? serial.done_latency_ms,
        bytes_per_sample: base.transport_health?.bytes_per_sample ?? serial.bytes_per_sample,
        sync_silence_retries: base.transport_health?.sync_silence_retries ?? serial.sync_silence_retries,
        sync_incomplete_retries: base.transport_health?.sync_incomplete_retries ?? serial.sync_incomplete_retries,
        sync_timeout_count: base.transport_health?.sync_timeout_count ?? serial.sync_timeout_count,
        transport_service_frame_budget: base.transport_health?.transport_service_frame_budget ?? serial.transport_service_frame_budget,
        sync_silence_resend_interval_ms: base.transport_health?.sync_silence_resend_interval_ms ?? serial.sync_silence_resend_interval_ms,
        sync_incomplete_backoff_ms: base.transport_health?.sync_incomplete_backoff_ms ?? serial.sync_incomplete_backoff_ms,
        copy_budget_source: base.transport_health?.copy_budget_source ?? serial.copy_budget_source,
        zero_copy_hot_path_count: base.transport_health?.zero_copy_hot_path_count ?? serial.zero_copy_hot_path_count,
        zero_copy_hot_path: base.transport_health?.zero_copy_hot_path ?? serial.zero_copy_hot_path,
        bounded_copy_path_count: base.transport_health?.bounded_copy_path_count ?? serial.bounded_copy_path_count,
        bounded_copy_max_payload_bytes: base.transport_health?.bounded_copy_max_payload_bytes ?? serial.bounded_copy_max_payload_bytes,
        max_tx_writes_per_frame: base.transport_health?.max_tx_writes_per_frame ?? serial.max_tx_writes_per_frame,
        coalesced_payload_max_bytes: base.transport_health?.coalesced_payload_max_bytes ?? serial.coalesced_payload_max_bytes,
        fault_counters: base.transport_health?.fault_counters ?? serial.fault_counters,
        coalesced_threshold_reason: base.transport_health?.coalesced_threshold_reason ?? serial.coalesced_threshold_reason,
        uart_driver_fault_count: base.transport_health?.uart_driver_fault_count ?? serial.uart_fault_count,
        queue_full_count: base.transport_health?.queue_full_count ?? serial.queue_full_count,
      };
      return {
        ...base,
        kind: cell.kind ?? base.kind,
        device: cell.device ?? base.device,
        dataset: cell.dataset ?? base.dataset,
        model: cell.model ?? base.model,
        transport: cell.transport ?? base.transport,
        data_pipeline: cell.data_pipeline ?? base.data_pipeline,
        stream_encoding: cell.stream_encoding ?? base.stream_encoding,
        onchip_attestation: base.onchip_attestation || cell.onchip_attestation,
        runs: {
          ...(base.runs || {}),
          requested: base.runs?.requested ?? runs.requested,
          successful: base.runs?.successful ?? runs.observed,
          total: base.runs?.total ?? runs.observed,
        },
        repetitions: {
          ...(base.repetitions || {}),
          requested: base.repetitions?.requested ?? runs.requested,
          observed: base.repetitions?.observed ?? runs.observed,
          stddev_available: base.repetitions?.stddev_available ?? runs.stddev,
          ci95_available: base.repetitions?.ci95_available ?? runs.ci95,
        },
        accuracy_final_test: base.accuracy_final_test ?? perf.accuracy,
        train_throughput_samples_s: base.train_throughput_samples_s ?? perf.train_throughput_samples_s,
        train_duration_s: base.train_duration_s ?? perf.train_duration_s,
        test_duration_s: base.test_duration_s ?? perf.test_duration_s,
        test_latency_ms: base.test_latency_ms ?? perf.test_latency_ms,
        latency_p95_ms: base.latency_p95_ms ?? perf.latency_p95_ms,
        latency_p99_ms: base.latency_p99_ms ?? perf.latency_p99_ms,
        latency_jitter_ms: base.latency_jitter_ms ?? perf.latency_jitter_ms,
        train_cycles_per_sample: base.train_cycles_per_sample ?? perf.train_cycles_per_sample,
        test_cycles_per_sample: base.test_cycles_per_sample ?? perf.test_cycles_per_sample,
        train_energy_uj_per_sample: base.train_energy_uj_per_sample ?? power.train_energy_uj_per_sample,
        test_energy_uj_per_sample: base.test_energy_uj_per_sample ?? power.infer_energy_uj_per_sample,
        resource_evidence: {
          ...(base.resource_evidence || {}),
          model_memory_bytes: base.resource_evidence?.model_memory_bytes ?? resource.model_memory_bytes,
          free_heap_bytes: base.resource_evidence?.free_heap_bytes ?? resource.free_heap_bytes,
          max_alloc_bytes: base.resource_evidence?.max_alloc_bytes ?? resource.max_alloc_bytes,
          peak_allocated_bytes: base.resource_evidence?.peak_allocated_bytes ?? resource.peak_allocated_bytes,
          fragmentation: base.resource_evidence?.fragmentation ?? resource.fragmentation,
          stack_high_watermark_bytes: base.resource_evidence?.stack_high_watermark_bytes ?? resource.stack_high_watermark_bytes,
          malloc_calls_during_init: base.resource_evidence?.malloc_calls_during_init ?? resource.malloc_calls_during_init,
          malloc_calls_during_training: base.resource_evidence?.malloc_calls_during_training ?? resource.malloc_calls_during_training,
          malloc_calls_during_testing: base.resource_evidence?.malloc_calls_during_testing ?? resource.malloc_calls_during_testing,
          no_heap_after_init: base.resource_evidence?.no_heap_after_init ?? resource.no_heap_after_init,
          firmware_size_bytes: base.resource_evidence?.firmware_size_bytes ?? resource.firmware_size_bytes,
          firmware_sha256: base.resource_evidence?.firmware_sha256 ?? resource.firmware_sha256,
          firmware_flash_budget_bytes: base.resource_evidence?.firmware_flash_budget_bytes ?? resource.firmware_flash_budget_bytes,
          firmware_flash_spare_bytes: base.resource_evidence?.firmware_flash_spare_bytes ?? resource.firmware_flash_spare_bytes,
          firmware_flash_utilization: base.resource_evidence?.firmware_flash_utilization ?? resource.firmware_flash_utilization,
          firmware_flash_budget_source: base.resource_evidence?.firmware_flash_budget_source ?? resource.firmware_flash_budget_source,
          firmware_flash_utilization_formula: base.resource_evidence?.firmware_flash_utilization_formula ?? resource.firmware_flash_utilization_formula,
          firmware_flash_spare_bytes_formula: base.resource_evidence?.firmware_flash_spare_bytes_formula ?? resource.firmware_flash_spare_bytes_formula,
          resource_contract: base.resource_evidence?.resource_contract ?? resource.resource_contract,
          firmware_path: base.resource_evidence?.firmware_path ?? resource.firmware_path,
        },
        environment: {
          ...(base.environment || {}),
          cpu_frequency_mhz: base.environment?.cpu_frequency_mhz ?? environment.cpu_frequency_mhz,
          configured_cpu_frequency_mhz: base.environment?.configured_cpu_frequency_mhz ?? environment.configured_cpu_frequency_mhz,
          cpu_frequency_gap_mhz: base.environment?.cpu_frequency_gap_mhz ?? environment.cpu_frequency_gap_mhz,
          psram_mode: base.environment?.psram_mode ?? environment.psram_mode,
          configured_psram_mode: base.environment?.configured_psram_mode ?? environment.configured_psram_mode,
        },
        transport_health: transportHealth,
        serial_certification: base.serial_certification || serial,
        _evidence_cell: cell,
      };
    });
  }

  function matrixRowKey(row) {
    return [
      row?.kind || '',
      row?.device || '',
      row?.dataset || '',
      row?.transport || '',
      String(row?.model || row?.configuration?.model || row?.configuration?.model_tag || '').toLowerCase(),
    ].join('\u001f');
  }

  function renderMetricHighlights(rows, report, meta) {
    const summary = report.summary || {};
    const matrix = summary.matrix_completeness || {};
    const audit = summary.evaluation_audit || {};
    const serialStatuses = rows
      .map(r => r.transport_health?.perfect_serial?.status || r.perfect_serial?.status)
      .filter(Boolean);
    const uartFaults = sumRows(rows, r => r.transport_health?.uart_driver_fault_count);
    const queueFull = sumRows(rows, r => r.transport_health?.queue_full_count);
    const trainSps = avgRows(rows, r => r.train_throughput_samples_s);
    const inferLatency = avgRows(rows, r => r.test_latency_ms);
    const trainEnergy = avgRows(rows, r => r.bench_power?.phases?.train?.energy_uj_per_sample ?? r.train_energy_uj_per_sample);
    const inferEnergy = avgRows(rows, r => r.bench_power?.phases?.infer?.energy_uj_per_sample ?? r.test_energy_uj_per_sample);
    const runtimePhase = summary.runtime_phase_evidence || {};
    const wallClock = summary.wall_clock_summary || {};
    const transportEvidence = summary.transport_performance_evidence || {};
    const transportOptimality = transportEvidence.transport_optimality || {};
    const transportThresholds = transportEvidence.efficiency_thresholds || {};
    const faultCounters = transportEvidence.fault_counters || {};
    const frameAccounting = transportEvidence.frame_accounting || {};
    const adapterBenchmark = transportEvidence.serial_adapter_benchmark || {};
    const bottleneck = transportOptimality.bottleneck_reason || transportOptimality.limiting_factor || '';
    const worstCells = summary.worst_cell_highlights || {};
    const worstLatency = worstCells.by_metric?.test_latency_ms;
    const worstUart = worstCells.by_metric?.uart_utilization;
    const worstQueue = worstCells.by_metric?.queue_full_count;
    const worstNote = [
      worstLatency?.row?.display ? `lat ${worstLatency.row.display}` : '',
      worstUart?.value != null ? `UART ${fmtNum(worstUart.value * 100, 1)}%` : '',
      worstQueue?.value ? `queue ${fmtNum(worstQueue.value, 0)}` : '',
    ].filter(Boolean).join(' · ') || `${worstCells.present_metrics ?? 0}/${worstCells.expected_metrics ?? 0} metrics`;
    const evidence = audit.verdict?.publication_ready || matrix.status || meta.state || '-';
    const actualCells = matrix.actual_expected_cells ?? rows.length;
    const expectedCells = matrix.expected_cells ?? rows.length;
    const elapsed = wallClock.critical_path_elapsed_s ?? wallClock.total_elapsed_s ?? wallClock.observed_cell_duration_s;
    const remaining = wallClock.projected_remaining_s;
    const cacheSkips = wallClock.cache?.skipped_cell_count ?? 0;
    const retryAttempts = wallClock.retry?.retry_attempt_count ?? 0;
    return `
      <div class="metric-ribbon">
        ${highlight('Matrix', matrix.status || '-', `${actualCells}/${expectedCells || '-'} cells`)}
        ${highlight('Wall clock', elapsed == null ? '-' : `${fmtNum(elapsed, 1)}s`, `${cacheSkips} cached · ${retryAttempts} retries${remaining == null ? '' : ` · ${fmtNum(remaining, 1)}s rem`}`)}
        ${highlight('Serial cert', serialStatuses.length ? summarizeStatuses(serialStatuses) : '-', `${uartFaults} UART faults · ${queueFull} queue full${transportThresholds.status ? ` · thresholds ${transportThresholds.status}` : ''}${faultCounters.status ? ` · faults ${faultCounters.status}` : ''}${frameAccounting.status ? ` · frames ${frameAccounting.status}` : ''}${adapterBenchmark.status ? ` · adapter ${adapterBenchmark.status}` : ''}${bottleneck ? ` · ${bottleneck}` : ''}`)}
        ${highlight('Runtime phases', runtimePhase.status || '-', `${runtimePhase.train_duration_rows ?? 0}/${runtimePhase.rows ?? rows.length} train · ${runtimePhase.test_duration_rows ?? 0}/${runtimePhase.rows ?? rows.length} infer`)}
        ${highlight('Training', trainSps == null ? '-' : `${fmtNum(trainSps, 1)} samples/s`, trainEnergy == null ? 'energy unavailable' : `${fmtNum(trainEnergy, 2)} uJ/sample`)}
        ${highlight('Inference', inferLatency == null ? '-' : `${fmtNum(inferLatency, 3)} ms`, inferEnergy == null ? 'energy unavailable' : `${fmtNum(inferEnergy, 2)} uJ/sample`)}
        ${highlight('Worst cell', worstCells.status || '-', worstNote)}
        ${highlight('Evidence', evidence, `${rows.length} metric row${rows.length === 1 ? '' : 's'}`)}
      </div>`;
  }

  function adapterBenchmarkLabel(row) {
    const bench = row?.transport_health?.serial_adapter_benchmark || {};
    const selected = bench.selected_config || {};
    if (!bench.adapter_id && !selected.drain_policy && !bench.sweep_sha256) return '-';
    return [
      bench.adapter_id || 'adapter',
      selected.drain_policy || '',
      selected.rx_buffer_size_bytes ? `rx ${selected.rx_buffer_size_bytes}` : '',
      selected.read_timeout_ms != null ? `${selected.read_timeout_ms}ms` : '',
    ].filter(Boolean).join(' · ');
  }

  function matrixColumnGroups() {
    // Keep these IDs aligned with MATRIX_VIEW_IDS so tests and deep-linking can rely on stable views.
    void MATRIX_VIEW_IDS;
    const runText = r => `${esc((r.runs?.successful ?? r.repetitions?.observed ?? 0) + '/' + (r.runs?.total ?? r.repetitions?.requested ?? 0))}`;
    const trainEnergy = r => r.bench_power?.phases?.train?.energy_uj_per_sample ?? statMean(r.train_energy_uj_per_sample);
    const inferEnergy = r => r.bench_power?.phases?.infer?.energy_uj_per_sample ?? statMean(r.test_energy_uj_per_sample);
    const flashUtil = r => r.resource_evidence?.firmware_flash_utilization != null ? r.resource_evidence.firmware_flash_utilization * 100 : null;
    const railV = r => r.environment?.rail_voltage_mV != null ? r.environment.rail_voltage_mV / 1000 : null;
    const uartUtil = r => r.transport_health?.uart_utilization != null ? r.transport_health.uart_utilization * 100 : null;
    const payloadEff = r => r.transport_health?.protocol_payload_efficiency != null ? r.transport_health.protocol_payload_efficiency * 100 : null;
    const payloadGap = r => r.transport_health?.payload_bps_gap_ratio != null ? r.transport_health.payload_bps_gap_ratio * 100 : null;
    const heapPressure = r => r.resource_evidence?.resource_contract?.heap_pressure_ratio != null ? r.resource_evidence.resource_contract.heap_pressure_ratio * 100 : null;
    const confusion = r => {
      const value = r.confusion_matrix || r.classification?.confusion_matrix || r.metrics?.confusion_matrix;
      if (!value) return '-';
      if (Array.isArray(value)) return esc(JSON.stringify(value));
      return esc(value);
    };
    const copyBudget = r => [
      r.transport_health?.zero_copy_hot_path_count != null ? `zc ${r.transport_health.zero_copy_hot_path_count}` : '',
      r.transport_health?.bounded_copy_path_count != null ? `bc ${r.transport_health.bounded_copy_path_count}` : '',
      r.transport_health?.max_tx_writes_per_frame != null ? `tx ${r.transport_health.max_tx_writes_per_frame}` : '',
    ].filter(Boolean).join(' / ') || '-';

    const identity = [
      { key: 'device', label: 'Device', value: r => esc(r.device || '-') },
      { key: 'dataset', label: 'Dataset', value: r => esc(r.dataset || '-') },
      { key: 'model', label: 'Model', value: r => esc(r.model || r.configuration?.model || r.configuration?.model_tag || '-') },
      { key: 'transport', label: 'Transport', value: r => esc(r.transport || '-') },
    ];
    return [
      {
        id: 'overview',
        label: 'Overview',
        columns: [
          ...identity,
          { key: 'pipeline', label: 'Pipeline', value: r => esc(r.data_pipeline || '-') },
          { key: 'runs', label: 'Runs', value: runText },
          { key: 'accuracy', label: 'Test acc', value: r => fmtStatPlus(r.accuracy_final_test, 4) },
          { key: 'f1', label: 'F1', value: r => fmtNum(r.f1_score, 4) },
          { key: 'train_sps', label: 'Train sps', value: r => fmtStatPlus(r.train_throughput_samples_s, 1) },
          { key: 'test_sps', label: 'Infer sps', value: r => fmtStatPlus(r.test_throughput_samples_s, 1) },
          { key: 'train_energy', label: 'Train uJ/sample', value: r => fmtNum(trainEnergy(r), 2) },
          { key: 'infer_energy', label: 'Infer uJ/sample', value: r => fmtNum(inferEnergy(r), 2) },
          { key: 'serial_cert', label: 'Serial cert', value: r => esc(r.transport_health?.perfect_serial?.status || r.perfect_serial?.status || '-') },
        ],
      },
      {
        id: 'accuracy',
        label: 'Accuracy',
        columns: [
          ...identity,
          { key: 'accuracy', label: 'Test acc', value: r => fmtStatPlus(r.accuracy_final_test, 4) },
          { key: 'precision', label: 'Precision', value: r => fmtNum(r.precision ?? r.classification?.precision, 4) },
          { key: 'recall', label: 'Recall', value: r => fmtNum(r.recall ?? r.classification?.recall, 4) },
          { key: 'balanced_accuracy', label: 'Balanced accuracy', value: r => fmtNum(r.balanced_accuracy ?? r.classification?.balanced_accuracy, 4) },
          { key: 'specificity', label: 'Specificity', value: r => fmtNum(r.specificity ?? r.classification?.specificity, 4) },
          { key: 'false_positive_rate', label: 'FPR', value: r => fmtNum(r.false_positive_rate ?? r.classification?.false_positive_rate, 4) },
          { key: 'false_negative_rate', label: 'FNR', value: r => fmtNum(r.false_negative_rate ?? r.classification?.false_negative_rate, 4) },
          { key: 'mcc', label: 'MCC', value: r => fmtNum(r.mcc ?? r.classification?.mcc, 4) },
          { key: 'confusion_matrix', label: 'Confusion', value: confusion },
        ],
      },
      {
        id: 'speed',
        label: 'Speed',
        columns: [
          ...identity,
          { key: 'train_sps', label: 'Train sps', value: r => fmtStatPlus(r.train_throughput_samples_s, 1) },
          { key: 'test_sps', label: 'Infer sps', value: r => fmtStatPlus(r.test_throughput_samples_s, 1) },
          { key: 'train_s', label: 'Train s', value: r => fmtStatPlus(r.train_duration_s, 4) },
          { key: 'infer_s', label: 'Infer s', value: r => fmtStatPlus(r.test_duration_s, 4) },
          { key: 'latency', label: 'Mean latency', value: r => `${fmtStatPlus(r.test_latency_ms, 3)} ms` },
          { key: 'p95', label: 'P95', value: r => `${fmtStatPlus(r.latency_p95_ms, 3)} ms` },
          { key: 'p99', label: 'P99', value: r => `${fmtStatPlus(r.latency_p99_ms, 3)} ms` },
          { key: 'jitter', label: 'Jitter', value: r => `${fmtStatPlus(r.latency_jitter_ms, 3)} ms` },
          { key: 'train_cycles', label: 'Train cycles/sample', value: r => fmtStatPlus(r.train_cycles_per_sample, 1) },
          { key: 'test_cycles', label: 'Infer cycles/sample', value: r => fmtStatPlus(r.test_cycles_per_sample, 1) },
        ],
      },
      {
        id: 'power',
        label: 'Power',
        columns: [
          ...identity,
          { key: 'train_energy', label: 'Train uJ/sample', value: r => fmtNum(trainEnergy(r), 2) },
          { key: 'infer_energy', label: 'Infer uJ/sample', value: r => fmtNum(inferEnergy(r), 2) },
          { key: 'train_power', label: 'Train P95 W', value: r => fmtNum(statMean(r.train_power_p95_w), 4) },
          { key: 'infer_power', label: 'Infer P95 W', value: r => fmtNum(statMean(r.test_power_p95_w), 4) },
          { key: 'rail', label: 'Rail V', value: r => fmtNum(railV(r), 3) },
          { key: 'temp', label: 'Temp C', value: r => fmtNum(r.environment?.temperature_c, 1) },
        ],
      },
      {
        id: 'transport',
        label: 'Transport',
        columns: [
          { key: 'device', label: 'Device', value: r => esc(r.device || '-') },
          { key: 'port', label: 'Serial', value: r => esc(r.metadata?.port || r.configuration?.port || '-') },
          { key: 'backend', label: 'Backend', value: r => esc(r.mcu_transport_backend || 'python') },
          { key: 'transport', label: 'Transport', value: r => esc(r.transport || '-') },
          { key: 'encoding', label: 'Encoding', value: r => esc(r.stream_encoding || '-') },
          { key: 'cert', label: 'Cert', value: r => esc(r.transport_health?.perfect_serial?.status || r.perfect_serial?.status || '-') },
          { key: 'bytes_per_sample', label: 'B/sample', value: r => fmtNum(r.transport_health?.bytes_per_sample, 1) },
          { key: 'uart_kbps', label: 'UART kbps', value: r => fmtNum(r.transport_health?.effective_uart_bps != null ? r.transport_health.effective_uart_bps / 1000 : null, 1) },
          { key: 'uart_util', label: 'UART util', value: r => `${fmtNum(uartUtil(r), 1)}%` },
          { key: 'payload_eff', label: 'Payload eff', value: r => `${fmtNum(payloadEff(r), 1)}%` },
          { key: 'payload_gap', label: 'Payload gap', value: r => `${fmtNum(payloadGap(r), 1)}%` },
          { key: 'copy_budget', label: 'Copy budget', value: copyBudget },
          { key: 'adapter_bench', label: 'Adapter bench', value: r => esc(adapterBenchmarkLabel(r)) },
          { key: 'queue_full', label: 'Q full', value: r => fmtNum(r.transport_health?.queue_full_count, 0) },
          { key: 'uart_faults', label: 'UART faults', value: r => fmtNum(r.transport_health?.uart_driver_fault_count, 0) },
        ],
      },
      {
        id: 'resources',
        label: 'Resources',
        columns: [
          ...identity,
          { key: 'model_kb', label: 'Model KB', value: r => fmtNum((r.resource_evidence?.model_memory_bytes ?? r.memory?.model_memory_bytes) / 1024, 1) },
          { key: 'heap_kb', label: 'Heap KB', value: r => fmtNum((r.resource_evidence?.free_heap_bytes ?? r.memory?.free_heap) / 1024, 1) },
          { key: 'max_alloc_kb', label: 'Max alloc KB', value: r => fmtNum((r.resource_evidence?.max_alloc_bytes ?? r.memory?.max_alloc) / 1024, 1) },
          { key: 'stack_kb', label: 'Stack free KB', value: r => fmtNum((r.resource_evidence?.stack_high_watermark_bytes ?? r.memory?.stack_high_watermark) / 1024, 1) },
          { key: 'fragmentation', label: 'Frag %', value: r => fmtNum((r.resource_evidence?.fragmentation ?? r.memory?.fragmentation) * 100, 2) },
          { key: 'train_allocs', label: 'Train allocs', value: r => fmtNum(r.resource_evidence?.malloc_calls_during_training ?? r.memory?.malloc_calls_during_training, 0) },
          { key: 'test_allocs', label: 'Test allocs', value: r => fmtNum(r.resource_evidence?.malloc_calls_during_testing ?? r.memory?.malloc_calls_during_testing, 0) },
          { key: 'no_heap_after_init', label: 'No heap', value: r => r.resource_evidence?.no_heap_after_init === true ? 'yes' : r.resource_evidence?.no_heap_after_init === false ? 'no' : '-' },
          { key: 'heap_pressure', label: 'Heap pressure', value: r => `${fmtNum(heapPressure(r), 1)}%` },
          { key: 'firmware_kb', label: 'FW KB', value: r => fmtNum(r.resource_evidence?.firmware_size_bytes != null ? r.resource_evidence.firmware_size_bytes / 1024 : null, 1) },
          { key: 'flash_util', label: 'Flash util', value: r => `${fmtNum(flashUtil(r), 2)}%` },
          { key: 'resource_contract', label: 'Resource contract', value: r => esc(r.resource_evidence?.resource_contract?.status || '-') },
        ],
      },
      {
        id: 'environment',
        label: 'Environment',
        columns: [
          { key: 'device', label: 'Device', value: r => esc(r.device || '-') },
          { key: 'serial', label: 'Serial', value: r => esc(r.metadata?.port || r.configuration?.port || '-') },
          { key: 'clock', label: 'Clock', value: r => r.environment?.cpu_frequency_mhz != null ? `${fmtNum(r.environment.cpu_frequency_mhz, 0)} MHz` : '-' },
          { key: 'configured_clock', label: 'Configured clock', value: r => r.environment?.configured_cpu_frequency_mhz != null ? `${fmtNum(r.environment.configured_cpu_frequency_mhz, 0)} MHz` : '-' },
          { key: 'clock_gap', label: 'Clock gap', value: r => r.environment?.cpu_frequency_gap_mhz != null ? `${fmtNum(r.environment.cpu_frequency_gap_mhz, 2)} MHz` : '-' },
          { key: 'psram', label: 'PSRAM', value: r => esc(r.environment?.psram_mode || '-') },
          { key: 'configured_psram', label: 'Configured PSRAM', value: r => esc(r.environment?.configured_psram_mode || '-') },
          { key: 'rail', label: 'Rail V', value: r => fmtNum(railV(r), 3) },
          { key: 'firmware_freshness', label: 'FW proof', value: r => esc(r.firmware_freshness?.status || '-') },
          { key: 'raw_onchip', label: 'Raw on-chip', value: r => esc(r.onchip_attestation?.status || '-') },
        ],
      },
    ];
  }

  function renderGroupedMetricTable(rows, group) {
    return `
      <div class="table-scroll"><table class="matrix-table grouped ${esc(group.id)}">
        <thead><tr>${group.columns.map(c => `<th>${esc(c.label)}</th>`).join('')}</tr></thead>
        <tbody>${rows.map(r => `<tr>${group.columns.map(c => `<td>${c.value(r)}</td>`).join('')}</tr>`).join('')}</tbody>
      </table></div>`;
  }

  function renderMetricMatrix(rows, fromEvidence = false) {
    if (!rows.length) return '<p class="muted">No parsed workload metrics found yet.</p>';
    const groups = matrixColumnGroups();
    const panels = groups.map((group, index) => `
      <section class="matrix-view-panel ${index === 0 ? 'active' : ''}" data-matrix-view-panel="${esc(group.id)}">
        ${renderGroupedMetricTable(rows, group)}
      </section>`).join('');
    return `
      <h3 class="section-title">Comparison matrix${fromEvidence ? ' · evidence contract' : ''}</h3>
      <div class="matrix-view-tabs" data-matrix-tabs>
        ${groups.map((group, index) => `<button type="button" class="${index === 0 ? 'active' : ''}" data-matrix-view="${esc(group.id)}">${esc(group.label)}</button>`).join('')}
        <button type="button" data-matrix-view="raw">Raw evidence</button>
      </div>
      ${panels}
      <section class="matrix-view-panel" data-matrix-view-panel="raw">
        ${renderRawMetricMatrix(rows)}
      </section>`;
  }

  function bindMatrixViewTabs() {
    if (!resultsEl) return;
    resultsEl.querySelectorAll('[data-matrix-tabs]').forEach(tabs => {
      const buttons = Array.from(tabs.querySelectorAll('[data-matrix-view]'));
      buttons.forEach(button => {
        button.onclick = () => {
          const view = button.dataset.matrixView;
          buttons.forEach(b => b.classList.toggle('active', b === button));
          const root = tabs.parentElement || resultsEl;
          root.querySelectorAll('[data-matrix-view-panel]').forEach(panel => {
            panel.classList.toggle('active', panel.dataset.matrixViewPanel === view);
          });
        };
      });
    });
  }

  function renderRawMetricMatrix(rows) {
    return `
      <h3 class="section-title">Raw evidence</h3>
      <div class="table-scroll"><table class="matrix-table">
        <thead><tr>
          <th>Device</th><th>Serial</th><th>MCU</th><th>Evidence</th><th>Pipeline</th><th>Dataset</th><th>Model</th><th>Transport</th><th>Encoding</th><th>Preproc</th><th>Runs</th>
          <th>Test acc</th><th>F1</th><th>Train sps</th><th>Test sps</th><th>Train s</th><th>Infer s</th><th>Mean latency</th>
          <th>P95</th><th>P99</th><th>Jitter</th><th>Train cyc</th><th>Test cyc</th><th>Model KB</th><th>Heap KB</th><th>Max alloc KB</th><th>Stack free KB</th><th>No heap</th><th>Frag %</th><th>FW KB</th><th>FW proof</th><th>Flash util</th><th>Proto</th><th>Cert</th><th>B/sample</th><th>UART kbps</th><th>UART util</th><th>Payload eff</th><th>Limit</th><th>Copy budget</th><th>Host write</th><th>Host read</th><th>ACK</th><th>DONE</th><th>Reject</th><th>Seq</th><th>Queue</th><th>Q full</th><th>UART faults</th><th>Batch rec</th>
          <th>Train uJ/sample</th><th>Infer uJ/sample</th><th>Train P95 W</th><th>Infer P95 W</th><th>Rail V</th><th>Clock</th><th>PSRAM</th><th>Temp C</th>
        </tr></thead>
        <tbody>
          ${rows.map(r => {
            const trainPhase = r.bench_power?.phases?.train || {};
            const inferPhase = r.bench_power?.phases?.infer || {};
            const modelMemoryBytes = r.resource_evidence?.model_memory_bytes ?? r.memory?.model_memory_bytes;
            const freeHeapBytes = r.resource_evidence?.free_heap_bytes ?? r.memory?.free_heap;
            const maxAllocBytes = r.resource_evidence?.max_alloc_bytes ?? r.memory?.max_alloc;
            const peakAllocatedBytes = r.resource_evidence?.peak_allocated_bytes ?? r.memory?.peak_allocated;
            const stackFreeBytes = r.resource_evidence?.stack_high_watermark_bytes ?? r.memory?.stack_high_watermark;
            const mallocInit = r.resource_evidence?.malloc_calls_during_init ?? r.memory?.malloc_calls_during_init;
            const mallocTrain = r.resource_evidence?.malloc_calls_during_training ?? r.memory?.malloc_calls_during_training;
            const mallocTest = r.resource_evidence?.malloc_calls_during_testing ?? r.memory?.malloc_calls_during_testing;
            const noHeapAfterInit = r.resource_evidence?.no_heap_after_init ?? r.memory?.no_heap_after_init;
            const fragmentation = r.resource_evidence?.fragmentation ?? r.memory?.fragmentation;
            const resourceContract = r.resource_evidence?.resource_contract || {};
            const heapPressurePct = resourceContract.heap_pressure_ratio != null ? resourceContract.heap_pressure_ratio * 100 : null;
            const modelMemoryKb = modelMemoryBytes != null ? modelMemoryBytes / 1024 : null;
            const freeHeapKb = freeHeapBytes != null ? freeHeapBytes / 1024 : null;
            const maxAllocKb = maxAllocBytes != null ? maxAllocBytes / 1024 : null;
            const stackFreeKb = stackFreeBytes != null ? stackFreeBytes / 1024 : null;
            const fragmentationPct = fragmentation != null ? fragmentation * 100 : null;
            const railV = r.environment?.rail_voltage_mV != null ? r.environment.rail_voltage_mV / 1000 : null;
            const clock = r.environment?.cpu_frequency_mhz != null ? `${fmtNum(r.environment.cpu_frequency_mhz, 0)} MHz` : '-';
            const psram = r.environment?.psram_mode || '-';
            const configuredClock = r.environment?.configured_cpu_frequency_mhz;
            const clockGap = r.environment?.cpu_frequency_gap_mhz;
            const configuredPsram = r.environment?.configured_psram_mode;
            const temp = r.environment?.temperature_c != null ? fmtNum(r.environment.temperature_c, 1) : '-';
            const serialPort = r.metadata?.port || r.configuration?.port || '-';
            const serialBaud = r.metadata?.baud || r.configuration?.baud || r.transport_health?.configured_runner_baud || null;
            const preproc = r.device_preprocess?.mode || r.configuration?.online_preproc || '-';
            const fw = r.device_preprocess?.firmware || {};
            const onchipAttest = r.onchip_attestation || {};
            const fwMode = fw.attested
              ? `${fw.input_real ? 'raw' : 'packed'}/${fw.mode || '-'}`
              : '';
            const uartKbps = r.transport_health?.effective_uart_bps != null ? r.transport_health.effective_uart_bps / 1000 : null;
            const uartUtilPct = r.transport_health?.uart_utilization != null ? r.transport_health.uart_utilization * 100 : null;
            const uartGapPct = r.transport_health?.uart_gap_ratio != null ? r.transport_health.uart_gap_ratio * 100 : null;
            const payloadEffPct = r.transport_health?.protocol_payload_efficiency != null ? r.transport_health.protocol_payload_efficiency * 100 : null;
            const payloadGapPct = r.transport_health?.payload_bps_gap_ratio != null ? r.transport_health.payload_bps_gap_ratio * 100 : null;
            const payloadKbps = r.transport_health?.effective_payload_bps != null ? r.transport_health.effective_payload_bps / 1000 : null;
            const limit = r.transport_health?.transport_optimality || {};
            const limitUtilPct = limit.payload_utilization != null ? limit.payload_utilization * 100 : null;
            const limitGapPct = limit.payload_bps_gap_ratio != null ? limit.payload_bps_gap_ratio * 100 : null;
            const frameAcct = r.transport_health?.frame_accounting || {};
            const frameCategories = frameAcct.categories || {};
            const frameSummary = ['data', 'command', 'sync', 'ack', 'done', 'stats', 'telemetry', 'retries', 'invalid']
              .map(name => frameCategories[name]?.frames != null ? `${name}=${fmtNum(frameCategories[name].frames, 0)}` : '')
              .filter(Boolean)
              .join(' ');
            const hostWriteMs = r.transport_health?.host_write_elapsed_s != null ? r.transport_health.host_write_elapsed_s * 1000 : null;
            const copyBudget = [
              r.transport_health?.zero_copy_hot_path_count != null ? `zc ${r.transport_health.zero_copy_hot_path_count}` : '',
              r.transport_health?.bounded_copy_path_count != null ? `bc ${r.transport_health.bounded_copy_path_count}` : '',
              r.transport_health?.max_tx_writes_per_frame != null ? `tx ${r.transport_health.max_tx_writes_per_frame}` : '',
            ].filter(Boolean).join(' / ');
            const protoSource = r.transport_health?.protocol_stats_source || (r.transport_health?.firmware_stats_present ? 'firmware' : 'missing');
            const protoVersion = r.transport_health?.stats_version != null ? ` v${r.transport_health.stats_version}` : '';
            const serialCert = r.transport_health?.perfect_serial || r.perfect_serial || {};
            const serialBlocks = Array.isArray(serialCert.blocking_counters) ? serialCert.blocking_counters : [];
            const uartFaults = r.transport_health?.uart_driver_fault_count;
            const faultCounters = r.transport_health?.fault_counters || {};
            const faultNames = ['checksum_failures', 'decoder_resync_bytes', 'retry_events', 'stale_frames', 'dropped_bytes', 'incomplete_frames', 'bad_length_frames'];
            const faultSummary = faultCounters.counters ? faultNames
              .map(name => `${name}=${faultCounters.counters?.[name]?.value ?? '-'}`)
              .join('\\n') : '';
            const seqHealth = [
              r.transport_health?.sequence_gaps,
              r.transport_health?.duplicate_sequences,
              r.transport_health?.out_of_order_sequences,
            ].map(v => v ?? '-').join('/');
            const queueHealth = r.transport_health?.queue_high_watermark != null
              ? `${esc(r.transport_health.queue_high_watermark)}/${esc(r.transport_health?.queue_capacity ?? '-')}`
              : '-';
            const batchRecords = r.transport_health?.batch_record_count != null
              ? `${esc(r.transport_health.batch_record_count)}${r.transport_health?.batch_frame_count != null ? ` / ${esc(r.transport_health.batch_frame_count)}f` : ''}`
              : '-';
            const trainEnergy = trainPhase.energy_uj_per_sample ?? statMean(r.train_energy_uj_per_sample);
            const inferEnergy = inferPhase.energy_uj_per_sample ?? statMean(r.test_energy_uj_per_sample);
            const trainP95W = statMean(r.train_power_p95_w);
            const inferP95W = statMean(r.test_power_p95_w);
            const fwBytes = r.resource_evidence?.firmware_size_bytes;
            const fwKb = fwBytes != null ? fwBytes / 1024 : null;
            const flashUtilPct = r.resource_evidence?.firmware_flash_utilization != null
              ? r.resource_evidence.firmware_flash_utilization * 100
              : null;
            const flashSpareKb = r.resource_evidence?.firmware_flash_spare_bytes != null
              ? r.resource_evidence.firmware_flash_spare_bytes / 1024
              : null;
            const fwFresh = r.firmware_freshness || {};
            const trainUart = r.transport_health?.train_host_uart_bps != null ? `${fmtNum(r.transport_health.train_host_uart_bps / 1000, 1)} train kbps` : '';
            const testUart = r.transport_health?.test_host_uart_bps != null ? `${fmtNum(r.transport_health.test_host_uart_bps / 1000, 1)} test kbps` : '';
            return `<tr>
              <td>${esc(r.device)}</td>
              <td title="${esc(serialPort)}">${esc(serialPort)}${serialBaud ? `<small class="cell-subtle">${esc(serialBaud)} baud</small>` : ''}</td>
              <td title="${esc(r.mcu_transport_binary || '')}">${esc(r.mcu_transport_backend || 'python')}</td>
              <td title="${esc([r.tag_prefix, ...(r.result_files || [])].filter(Boolean).join('\\n'))}">${esc(r.result_discovery || '-')}</td>
              <td>${esc(r.data_pipeline || '-')}</td>
              <td>${esc(r.dataset || '-')}</td>
              <td>${esc(r.model || r.configuration?.model || r.configuration?.model_tag || '-')}</td>
              <td>${esc(r.transport || '-')}</td>
              <td>${esc(r.stream_encoding || '-')}</td>
              <td title="${esc([
                fw.attested ? `firmware ${fwMode}, model ${fw.model || '-'}` : 'firmware attestation missing',
                onchipAttest.status ? `onchip=${onchipAttest.status}` : '',
                onchipAttest.raw_wire_frame_type ? `wire_frame=${onchipAttest.raw_wire_frame_type}` : '',
                onchipAttest.raw_wire_payload_layout ? `wire_layout=${onchipAttest.raw_wire_payload_layout}` : '',
                onchipAttest.raw_wire_dtype ? `wire_dtype=${onchipAttest.raw_wire_dtype}` : '',
                Array.isArray(onchipAttest.blocking_reasons) && onchipAttest.blocking_reasons.length ? `blocks=${onchipAttest.blocking_reasons.join(',')}` : '',
              ].filter(Boolean).join('\\n'))}">
                ${esc(preproc)}${fwMode ? `<small class="cell-subtle">fw ${esc(fwMode)}</small>` : ''}${onchipAttest.status ? `<small class="cell-subtle">raw ${esc(onchipAttest.status)}</small>` : ''}
              </td>
              <td title="${esc(r.repetitions ? `requested=${r.repetitions.requested ?? '-'} stddev=${r.repetitions.stddev_available ?? '-'} ci95=${r.repetitions.ci95_available ?? '-'}` : '')}">
                ${esc((r.runs?.successful ?? r.repetitions?.observed ?? 0) + '/' + (r.runs?.total ?? r.repetitions?.requested ?? 0))}
              </td>
              <td>${fmtStatPlus(r.accuracy_final_test, 4)}</td>
              <td>${fmtNum(r.f1_score, 4)}</td>
              <td>${fmtStatPlus(r.train_throughput_samples_s, 1)}</td>
              <td>${fmtStatPlus(r.test_throughput_samples_s, 1)}</td>
              <td title="training wake-active duration">${fmtStatPlus(r.train_duration_s, 4)}</td>
              <td title="inference wake-active duration">${fmtStatPlus(r.test_duration_s, 4)}</td>
              <td>${fmtStatPlus(r.test_latency_ms, 3)} ms</td>
              <td title="${esc(r.latency_tail_source || '')}">${fmtStatPlus(r.latency_p95_ms, 3)} ms</td>
              <td title="${esc(r.latency_tail_source || '')}">${fmtStatPlus(r.latency_p99_ms, 3)} ms</td>
              <td title="${esc(r.latency_tail_source || '')}">${fmtStatPlus(r.latency_jitter_ms, 3)} ms</td>
              <td title="model training cycles per sample">${fmtStatPlus(r.train_cycles_per_sample, 1)}</td>
              <td title="model inference cycles per sample">${fmtStatPlus(r.test_cycles_per_sample, 1)}</td>
              <td>${fmtNum(modelMemoryKb, 1)}</td>
              <td title="${esc(freeHeapBytes != null ? `${freeHeapBytes} free heap bytes` : 'free heap missing')}">${fmtNum(freeHeapKb, 1)}</td>
              <td title="${esc([
                maxAllocBytes != null ? `${maxAllocBytes} largest alloc bytes` : 'largest allocation missing',
                peakAllocatedBytes != null ? `peak=${peakAllocatedBytes} bytes` : '',
                resourceContract.status ? `contract=${resourceContract.status}` : '',
                resourceContract.limiting_resource ? `limiting=${resourceContract.limiting_resource}` : '',
                resourceContract.heap_pressure_formula ? `heap_formula=${resourceContract.heap_pressure_formula}` : '',
                heapPressurePct != null ? `heap_pressure=${fmtNum(heapPressurePct, 2)}%` : '',
              ].filter(Boolean).join('\\n'))}">${fmtNum(maxAllocKb, 1)}${resourceContract.status ? `<small class="cell-subtle">res ${esc(resourceContract.status)}</small>` : ''}</td>
              <td title="${esc(stackFreeBytes != null ? `${stackFreeBytes} stack high-water free bytes` : 'stack high-water missing')}">${fmtNum(stackFreeKb, 1)}</td>
              <td title="${esc([
                mallocInit != null ? `init=${mallocInit}` : 'init allocation evidence missing',
                mallocTrain != null ? `train=${mallocTrain}` : 'train allocation evidence missing',
                mallocTest != null ? `test=${mallocTest}` : 'test allocation evidence missing',
                noHeapAfterInit != null ? `no_heap_after_init=${noHeapAfterInit}` : '',
              ].filter(Boolean).join('\\n'))}">${noHeapAfterInit === true ? 'yes' : noHeapAfterInit === false ? 'no' : '-'}<small class="cell-subtle">T ${fmtNum(mallocTrain, 0)} / I ${fmtNum(mallocTest, 0)}</small></td>
              <td>${fmtNum(fragmentationPct, 2)}</td>
              <td title="${esc([r.resource_evidence?.firmware_path, r.resource_evidence?.firmware_sha256].filter(Boolean).join('\\n'))}">${fmtNum(fwKb, 1)}</td>
              <td title="${esc([
                fwFresh.evidence_path ? `evidence=${fwFresh.evidence_path}` : '',
                fwFresh.input_sha256 ? `input=${fwFresh.input_sha256}` : '',
                fwFresh.firmware_source_sha256 ? `source=${fwFresh.firmware_source_sha256}` : '',
                fwFresh.reason || '',
              ].filter(Boolean).join('\\n'))}">${esc(fwFresh.status || '-')}</td>
              <td title="${esc([
                r.resource_evidence?.firmware_flash_budget_bytes != null ? `budget=${r.resource_evidence.firmware_flash_budget_bytes} bytes` : '',
                r.resource_evidence?.firmware_flash_budget_source ? `budget_source=${r.resource_evidence.firmware_flash_budget_source}` : '',
                r.resource_evidence?.firmware_flash_utilization_formula ? `util_formula=${r.resource_evidence.firmware_flash_utilization_formula}` : '',
                r.resource_evidence?.firmware_flash_spare_bytes_formula ? `spare_formula=${r.resource_evidence.firmware_flash_spare_bytes_formula}` : '',
                r.resource_evidence?.firmware_flash_spare_bytes != null ? `spare=${fmtNum(flashSpareKb, 1)} KB` : '',
              ].filter(Boolean).join('\\n'))}">${fmtNum(flashUtilPct, 2)}%</td>
              <td title="${esc(r.transport_health?.firmware_stats_present ? 'firmware-sourced protocol statistics' : 'host-only or missing protocol statistics')}">${esc(protoSource)}${esc(protoVersion)}</td>
              <td title="${esc([
                serialBlocks.length ? serialBlocks.join('\\n') : 'all strict serial counters clean',
                r.transport_health?.sync_silence_retries != null ? `sync_silence=${r.transport_health.sync_silence_retries}` : '',
                r.transport_health?.sync_incomplete_retries != null ? `sync_incomplete=${r.transport_health.sync_incomplete_retries}` : '',
                r.transport_health?.sync_timeout_count != null ? `sync_timeout=${r.transport_health.sync_timeout_count}` : '',
                r.transport_health?.sync_silence_resend_interval_ms != null ? `sync_resend=${r.transport_health.sync_silence_resend_interval_ms}ms` : '',
                r.transport_health?.sync_incomplete_backoff_ms != null ? `busy_backoff=${r.transport_health.sync_incomplete_backoff_ms}ms` : '',
                r.transport_health?.transport_service_frame_budget != null ? `service_budget=${r.transport_health.transport_service_frame_budget} frames` : '',
              ].filter(Boolean).join('\\n'))}">${esc(serialCert.status || '-')}</td>
              <td>${fmtNum(r.transport_health?.bytes_per_sample, 1)}</td>
              <td title="${esc([r.transport_health?.effective_uart_bps_source, trainUart, testUart].filter(Boolean).join('\\n'))}">${fmtNum(uartKbps, 1)}</td>
              <td title="${esc([
                r.transport_health?.theoretical_limit_source || 'theoretical limit missing',
                r.transport_health?.theoretical_limit_assumption,
                r.transport_health?.theoretical_uart_bps_formula ? `limit_formula=${r.transport_health.theoretical_uart_bps_formula}` : '',
                r.transport_health?.uart_gap_bps_formula ? `gap_formula=${r.transport_health.uart_gap_bps_formula}` : '',
                r.transport_health?.uart_gap_ratio_formula ? `gap_ratio_formula=${r.transport_health.uart_gap_ratio_formula}` : '',
                r.transport_health?.theoretical_uart_bps != null ? `limit=${r.transport_health.theoretical_uart_bps} bps` : '',
                r.transport_health?.uart_gap_bps != null ? `gap=${fmtNum(r.transport_health.uart_gap_bps / 1000, 1)} kbps` : '',
              ].filter(Boolean).join('\\n'))}">${fmtNum(uartUtilPct, 1)}${uartGapPct != null ? `<small class="cell-subtle">gap ${fmtNum(uartGapPct, 1)}%</small>` : ''}</td>
              <td title="${esc([
                r.transport_health?.protocol_payload_efficiency_source || 'observed wire bytes minus ABI frame overhead',
                r.transport_health?.protocol_overhead_source,
                r.transport_health?.protocol_payload_efficiency_formula ? `eff_formula=${r.transport_health.protocol_payload_efficiency_formula}` : '',
                r.transport_health?.theoretical_payload_bps_formula ? `limit_formula=${r.transport_health.theoretical_payload_bps_formula}` : '',
                r.transport_health?.payload_bps_gap_formula ? `gap_formula=${r.transport_health.payload_bps_gap_formula}` : '',
                r.transport_health?.payload_bps_gap_ratio_formula ? `gap_ratio_formula=${r.transport_health.payload_bps_gap_ratio_formula}` : '',
                r.transport_health?.effective_payload_bps != null ? `payload=${fmtNum(payloadKbps, 1)} kbps` : '',
                r.transport_health?.theoretical_payload_bps != null ? `limit=${fmtNum(r.transport_health.theoretical_payload_bps / 1000, 1)} kbps` : '',
                r.transport_health?.payload_bps_gap != null ? `gap=${fmtNum(r.transport_health.payload_bps_gap / 1000, 1)} kbps` : '',
                frameAcct.status ? `frame_accounting=${frameAcct.status}` : '',
                frameSummary ? `frames ${frameSummary}` : '',
                frameAcct.observed_payload_efficiency != null ? `observed_frame_eff=${fmtNum(frameAcct.observed_payload_efficiency * 100, 1)}%` : '',
              ].filter(Boolean).join('\\n'))}">${fmtNum(payloadEffPct, 1)}${payloadGapPct != null ? `<small class="cell-subtle">gap ${fmtNum(payloadGapPct, 1)}%</small>` : ''}</td>
              <td title="${esc([
                limit.schema || '',
                limit.limit_model ? `limit=${limit.limit_model}` : '',
                limit.theoretical_limit_assumption,
                limit.limiting_factor ? `limiting=${limit.limiting_factor}` : '',
                limit.theoretical_payload_bps != null ? `payload_limit=${fmtNum(limit.theoretical_payload_bps / 1000, 1)} kbps` : '',
                limit.effective_payload_bps != null ? `payload_effective=${fmtNum(limit.effective_payload_bps / 1000, 1)} kbps` : '',
                limit.payload_bps_gap != null ? `payload_gap=${fmtNum(limit.payload_bps_gap / 1000, 1)} kbps` : '',
                limit.payload_bps_gap_ratio_formula ? `gap_ratio_formula=${limit.payload_bps_gap_ratio_formula}` : '',
              ].filter(Boolean).join('\\n'))}">${esc(limit.gap_class || '-')}${limitUtilPct != null ? `<small class="cell-subtle">${fmtNum(limitUtilPct, 1)}% util</small>` : ''}${limitGapPct != null ? `<small class="cell-subtle">gap ${fmtNum(limitGapPct, 1)}%</small>` : ''}</td>
              <td title="${esc([
                r.transport_health?.copy_budget_source,
                Array.isArray(r.transport_health?.zero_copy_hot_path) ? `zero_copy=${r.transport_health.zero_copy_hot_path.join(',')}` : '',
                r.transport_health?.bounded_copy_max_payload_bytes != null ? `bounded_max=${r.transport_health.bounded_copy_max_payload_bytes} bytes` : '',
                r.transport_health?.coalesced_payload_max_bytes != null ? `coalesced_max=${r.transport_health.coalesced_payload_max_bytes} bytes` : '',
                r.transport_health?.coalesced_threshold_reason,
              ].filter(Boolean).join('\\n'))}">${esc(copyBudget || '-')}</td>
              <td title="${esc([
                r.transport_health?.host_tx_bytes != null ? `host tx=${r.transport_health.host_tx_bytes} bytes` : '',
                r.transport_health?.host_write_calls != null ? `calls=${r.transport_health.host_write_calls}` : '',
                r.transport_health?.host_write_elapsed_s != null ? `elapsed=${fmtNum(r.transport_health.host_write_elapsed_s, 6)} s` : '',
                r.transport_health?.host_write_latency_ms != null ? `latency=${fmtStatPlus(r.transport_health.host_write_latency_ms, 3)} ms` : '',
              ].filter(Boolean).join('\\n'))}">${fmtNum(hostWriteMs, 2)} ms${r.transport_health?.host_write_calls != null ? `<small class="cell-subtle">${esc(r.transport_health.host_write_calls)} calls</small>` : ''}</td>
              <td title="host serial read latency distribution">${fmtStatPlus(r.transport_health?.host_read_latency_ms, 3)} ms</td>
              <td title="outbound frame to matching ACK latency">${fmtStatPlus(r.transport_health?.ack_latency_ms, 3)} ms</td>
              <td title="command or phase start to matching DONE latency">${fmtStatPlus(r.transport_health?.done_latency_ms, 3)} ms</td>
              <td>${fmtNum(r.transport_health?.rejection_rate, 4)}</td>
              <td title="gaps/duplicates/out-of-order">${esc(seqHealth)}</td>
              <td>${queueHealth}</td>
              <td>${fmtNum(r.transport_health?.queue_full_count, 0)}</td>
              <td title="${esc([
                `fifo=${r.transport_health?.uart_rx_fifo_overflow_count ?? '-'}`,
                `buffer=${r.transport_health?.uart_rx_buffer_full_count ?? '-'}`,
                `break=${r.transport_health?.uart_rx_break_count ?? '-'}`,
                `parity=${r.transport_health?.uart_parity_error_count ?? '-'}`,
                `frame=${r.transport_health?.uart_frame_error_count ?? '-'}`,
                faultCounters.status ? `fault_counters=${faultCounters.status}` : '',
                faultSummary,
              ].filter(Boolean).join('\\n'))}">${fmtNum(uartFaults, 0)}</td>
              <td>${batchRecords}</td>
              <td>${fmtNum(trainEnergy, 2)}</td>
              <td>${fmtNum(inferEnergy, 2)}</td>
              <td>${fmtNum(trainP95W, 4)}</td>
              <td>${fmtNum(inferP95W, 4)}</td>
              <td>${fmtNum(railV, 3)}</td>
              <td title="${esc([
                r.environment?.clock_source || '',
                configuredClock != null ? `configured=${fmtNum(configuredClock, 0)} MHz` : '',
                clockGap != null ? `gap=${fmtNum(clockGap, 2)} MHz` : '',
              ].filter(Boolean).join('\\n'))}">${esc(clock)}</td>
              <td title="${esc([
                r.environment?.psram_source || '',
                configuredPsram ? `configured=${configuredPsram}` : '',
              ].filter(Boolean).join('\\n'))}">${esc(psram)}</td>
              <td title="${esc(r.environment?.temperature_source || 'not measured')}">${esc(temp)}</td>
            </tr>`;
          }).join('')}
        </tbody>
      </table></div>`;
  }

  function renderPowerPhases(phases) {
    const rows = phases.filter(p => ['ready', 'train', 'infer'].includes(p.phase));
    if (!rows.length) return '';
    return `
      <h3 class="section-title">Bench power phases</h3>
      <div class="table-scroll"><table class="matrix-table">
        <thead><tr><th>Label</th><th>Phase</th><th>Duration</th><th>Mean current</th><th>Current std</th><th>Mean power</th><th>Power std</th><th>Energy</th></tr></thead>
        <tbody>${rows.map(p => `<tr>
          <td>${esc(p.label)}</td><td>${esc(p.phase)}</td><td>${fmtNum(p.duration_s, 2)}s</td>
          <td>${fmtNum(p.current_uA_mean, 1)} uA</td><td>${fmtNum(p.current_uA_std, 1)} uA</td>
          <td>${fmtNum(p.power_mW_mean, 3)} mW</td><td>${fmtNum(p.power_mW_std, 3)} mW</td><td>${fmtNum(p.energy_mJ, 3)} mJ</td>
        </tr>`).join('')}</tbody>
      </table></div>`;
  }

  function highlight(label, value, note) {
    return `<div class="metric-tile"><label>${esc(label)}</label><b>${esc(value)}</b><small>${esc(note || '')}</small></div>`;
  }

  function summarizeStatuses(values) {
    const counts = values.reduce((acc, value) => {
      acc[value] = (acc[value] || 0) + 1;
      return acc;
    }, {});
    return Object.entries(counts).map(([status, count]) => `${status} ${count}`).join(', ');
  }

  function avgRows(rows, pick) {
    const values = rows
      .map(row => statMean(pick(row)))
      .filter(v => v !== null && v !== undefined && !Number.isNaN(Number(v)))
      .map(Number);
    if (!values.length) return null;
    return values.reduce((total, value) => total + value, 0) / values.length;
  }

  function sumRows(rows, pick) {
    return rows.reduce((total, row) => {
      const value = Number(pick(row));
      return total + (Number.isFinite(value) ? value : 0);
    }, 0);
  }

  function chipGroup(title, name, options, selected, disabled = false) {
    const sel = new Set(selected || []);
    return `<div class="chip-group ${disabled ? 'disabled' : ''}">
      <label>${esc(title)}</label>
      <div>${options.map(v => `
        <label class="choice-chip">
          <input type="checkbox" name="${name}" value="${esc(v)}" ${sel.has(v) || (disabled && v === 'raw') ? 'checked' : ''} ${disabled ? 'disabled' : ''}/>
          <span>${esc(v)}</span>
        </label>`).join('')}</div>
    </div>`;
  }

  function check(id, label, checked) {
    return `<label class="toggle-line"><input type="checkbox" id="${id}" ${checked ? 'checked' : ''}/> ${esc(label)}</label>`;
  }

  function fmtStatPlus(v, digits = 3) {
    if (!v || typeof v !== 'object') return fmtNum(v, digits);
    if (v.mean === null || v.mean === undefined) return '-';
    const mean = Number(v.mean).toFixed(digits);
    if ((v.n || 0) > 1 && v.std !== null && v.std !== undefined) {
      return `${mean} ± ${Number(v.std).toFixed(digits)}`;
    }
    return mean;
  }

  function statMean(v) {
    if (v && typeof v === 'object') return v.mean;
    return v;
  }

  function fmtNum(v, digits = 3) {
    if (v === null || v === undefined || Number.isNaN(Number(v))) return '-';
    return Number(v).toFixed(digits);
  }

  function shortHash(value) {
    return value ? String(value).slice(0, 10) : '-';
  }

  return {
    init,
    setRelays,
    setDevices,
    setBenchStatus,
    setJobs,
    setStartupReconciliation,
    renderStatus,
    onJob,
    onJobLog,
    onExternalOutput,
    showRecordingMeta,
  };
})();

function esc(s) {
  return String(s ?? '').replace(/[&<>"]/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]));
}
