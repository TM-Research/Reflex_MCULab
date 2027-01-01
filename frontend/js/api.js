// Thin REST wrapper. All endpoints are same-origin.
const API = (() => {
  async function req(method, path, body) {
    const opts = { method, headers: {} };
    if (body !== undefined) {
      opts.headers['Content-Type'] = 'application/json';
      opts.body = JSON.stringify(body);
    }
    const res = await fetch(path, opts);
    if (!res.ok) {
      let detail = res.statusText;
      try { detail = (await res.json()).detail || detail; } catch (e) {}
      throw new Error(detail);
    }
    const ct = res.headers.get('content-type') || '';
    return ct.includes('application/json') ? res.json() : res.text();
  }

  return {
    status: () => req('GET', '/api/status'),

    // relays
    relays: () => req('GET', '/api/relays'),
    setRelay: (ch, on) => req('POST', `/api/relays/${ch}`, { on }),
    setRelays: (states) => req('POST', '/api/relays/bulk', { states }),
    allOff: () => req('POST', '/api/relays/all_off'),
    renameRelays: (names) => req('POST', '/api/relays/rename', { names }),

    // ppk2
    ppk2: () => req('GET', '/api/ppk2'),
    ppkConnect: (port) => req('POST', `/api/ppk2/connect${port ? `?port=${encodeURIComponent(port)}` : ''}`),
    ppkDisconnect: () => req('POST', '/api/ppk2/disconnect'),
    ppkConfig: (mode, mv) => req('POST', '/api/ppk2/config', { mode, source_voltage_mv: mv }),
    ppkDut: (on) => req('POST', '/api/ppk2/dut', { on }),
    ppkStart: () => req('POST', '/api/ppk2/start'),
    ppkStop: () => req('POST', '/api/ppk2/stop'),

    // experiments
    runExperiment: (def) => req('POST', '/api/experiments/run', def),
    experimentSchemas: () => req('GET', '/api/experiments/schemas'),
    submitExperimentJob: (definition, client_request_id) => req('POST', '/api/experiments/jobs', {
      schema_id: 'experiment.v1',
      definition,
      client_request_id,
    }),
    experimentJobs: () => req('GET', '/api/experiments/jobs'),
    experimentJob: (jobId) => req('GET', `/api/experiments/jobs/${encodeURIComponent(jobId)}`),
    resumeExperimentJob: (jobId, client_request_id) => req('POST', `/api/experiments/jobs/${encodeURIComponent(jobId)}/resume`, {
      schema_id: 'experiment-resume-request.v1',
      client_request_id,
    }),
    experimentPipelineComparisons: () => req('GET', '/api/experiments/pipeline-comparisons'),
    experimentArtifactUrl: (name) => `/api/experiments/artifacts/download?name=${encodeURIComponent(name)}`,
    stopExperimentJob: (jobId) => req('POST', `/api/experiments/jobs/${encodeURIComponent(jobId)}/stop`),
    experimentJobLogStreams: (jobId) => req('GET', `/api/experiments/jobs/${encodeURIComponent(jobId)}/logs`),
    experimentJobLogDownloadUrl: (jobId, stream = 'workload') =>
      `/api/experiments/jobs/${encodeURIComponent(jobId)}/logs/${encodeURIComponent(stream)}/download`,
    experimentJobLog: (jobId, stream = 'workload', offset = 0, limit = 65536) =>
      req('GET', `/api/experiments/jobs/${encodeURIComponent(jobId)}/logs/${encodeURIComponent(stream)}?offset=${offset}&limit=${limit}`),
    stopExperiment: () => req('POST', '/api/experiments/stop'),
    experimentStatus: () => req('GET', '/api/experiments/status'),

    // devices
    devices: () => req('GET', '/api/devices'),
    serialPorts: () => req('GET', '/api/serial/ports'),
    serialLocks: () => req('GET', '/api/serial/locks'),
    cleanupSerialLocks: () => req('POST', '/api/serial/locks/cleanup'),
    releaseSerialLock: (lockId, force_live = false, reason = '') =>
      req('POST', `/api/serial/locks/${encodeURIComponent(lockId)}/release`, { force_live, reason }),
    automap: () => req('POST', '/api/devices/automap'),
    detectBaud: () => req('POST', '/api/devices/detect-baud'),
    deviceReport: () => req('GET', '/api/devices/report'),
    devicePower: (id, on) => req('POST', `/api/devices/${id}/power`, { on }),
    deviceReset: (id) => req('POST', `/api/devices/${id}/reset`),
    deviceBootloader: (id) => req('POST', `/api/devices/${id}/bootloader`),
    consoleOpen: (id, baud) => req('POST', `/api/devices/${id}/console/open`, { baud }),
    consoleClose: (id) => req('POST', `/api/devices/${id}/console/close`),
    consoleWrite: (id, data, newline = true) => req('POST', `/api/devices/${id}/console/write`, { data, newline }),
    consoleRecent: (id) => req('GET', `/api/devices/${id}/console/recent`),
    assignPort: (id, serial_port) => req('POST', `/api/devices/${id}/port`, { serial_port }),
    deviceConfig: (id, cfg) => req('POST', `/api/devices/${id}/config`, cfg),
    flash: (id, images, baud) => req('POST', `/api/devices/${id}/flash`, { images, baud }),
    firmware: () => req('GET', '/api/firmware'),
    deleteFirmware: (name) => req('DELETE', `/api/firmware/${encodeURIComponent(name)}`),
    uploadFirmware: async (file) => {
      const fd = new FormData(); fd.append('file', file);
      const res = await fetch('/api/firmware', { method: 'POST', body: fd });
      if (!res.ok) throw new Error((await res.json().catch(() => ({}))).detail || res.statusText);
      return res.json();
    },

    // recordings
    recordings: () => req('GET', '/api/recordings'),
    recordingMeta: (meta) => req('GET', `/api/recordings/${encodeURIComponent(meta)}/meta`),
    deleteRecording: (runId) => req('DELETE', `/api/recordings/${encodeURIComponent(runId)}`),
    downloadUrl: (csv) => `/api/recordings/${encodeURIComponent(csv)}/download`,
  };
})();
