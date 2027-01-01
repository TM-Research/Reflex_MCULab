// Dependency-free realtime line chart on a <canvas>.
// Plots current over a rolling time window with autoscaling and a min/max band.
class RealtimeChart {
  constructor(canvas, opts = {}) {
    this.canvas = canvas;
    this.ctx = canvas.getContext('2d');
    this.windowS = opts.windowS || 30;       // seconds shown
    this.maxPoints = opts.maxPoints || 4000;
    this.points = [];                         // {t, v, lo, hi}
    this.running = false;
    this._resize();
    window.addEventListener('resize', () => this._resize());
  }

  _resize() {
    const dpr = window.devicePixelRatio || 1;
    const rect = this.canvas.getBoundingClientRect();
    const h = this.canvas.height || 240;
    this.canvas.width = rect.width * dpr;
    this.canvas.height = h * dpr;
    this.ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    this.w = rect.width;
    this.h = h;
  }

  push(p) {
    this.points.push({ t: p.t, v: p.current_ua, lo: p.min_ua ?? p.current_ua, hi: p.max_ua ?? p.current_ua });
    const cutoff = p.t - this.windowS * 1.2;
    while (this.points.length > this.maxPoints || (this.points.length && this.points[0].t < cutoff)) {
      this.points.shift();
    }
  }

  clear() { this.points = []; }

  start() { if (!this.running) { this.running = true; this._loop(); } }
  stop() { this.running = false; }

  _loop() {
    if (!this.running) return;
    this.draw();
    requestAnimationFrame(() => this._loop());
  }

  // Format current adaptively (uA / mA / A).
  static fmt(uA) {
    const a = Math.abs(uA);
    if (a >= 1e6) return (uA / 1e6).toFixed(3) + ' A';
    if (a >= 1e3) return (uA / 1e3).toFixed(2) + ' mA';
    return uA.toFixed(1) + ' µA';
  }

  draw() {
    const { ctx, w, h } = this;
    ctx.clearRect(0, 0, w, h);
    const padL = 64, padR = 12, padT = 12, padB = 22;
    const plotW = w - padL - padR, plotH = h - padT - padB;

    const pts = this.points;
    if (pts.length < 2) {
      ctx.fillStyle = '#5b6675';
      ctx.font = '13px sans-serif';
      ctx.fillText('Waiting for samples…', padL, h / 2);
      return;
    }

    const tEnd = pts[pts.length - 1].t;
    const tStart = tEnd - this.windowS;
    let vmin = Infinity, vmax = -Infinity;
    for (const p of pts) {
      if (p.t < tStart) continue;
      if (p.lo < vmin) vmin = p.lo;
      if (p.hi > vmax) vmax = p.hi;
    }
    if (!isFinite(vmin)) { vmin = 0; vmax = 1; }
    if (vmax === vmin) { vmax += 1; vmin -= 1; }
    const pad = (vmax - vmin) * 0.12;
    vmin = Math.max(0, vmin - pad); vmax = vmax + pad;

    const X = (t) => padL + ((t - tStart) / (this.windowS)) * plotW;
    const Y = (v) => padT + (1 - (v - vmin) / (vmax - vmin)) * plotH;

    // grid + y labels
    ctx.strokeStyle = '#222b38'; ctx.fillStyle = '#6b7686';
    ctx.font = '11px sans-serif'; ctx.lineWidth = 1;
    const rows = 4;
    for (let i = 0; i <= rows; i++) {
      const v = vmin + (vmax - vmin) * (i / rows);
      const y = Y(v);
      ctx.beginPath(); ctx.moveTo(padL, y); ctx.lineTo(w - padR, y); ctx.stroke();
      ctx.fillText(RealtimeChart.fmt(v), 6, y + 3);
    }
    // x labels (relative seconds)
    for (let i = 0; i <= 3; i++) {
      const t = tStart + (this.windowS) * (i / 3);
      const x = X(t);
      ctx.fillText((t - tEnd).toFixed(0) + 's', x - 8, h - 6);
    }

    // min/max band
    ctx.beginPath();
    let started = false;
    for (const p of pts) { if (p.t < tStart) continue; const x = X(p.t); const y = Y(p.hi); started ? ctx.lineTo(x, y) : (ctx.moveTo(x, y), started = true); }
    for (let i = pts.length - 1; i >= 0; i--) { const p = pts[i]; if (p.t < tStart) continue; ctx.lineTo(X(p.t), Y(p.lo)); }
    ctx.closePath();
    ctx.fillStyle = 'rgba(74,168,255,0.12)'; ctx.fill();

    // mean line
    ctx.beginPath(); started = false;
    for (const p of pts) { if (p.t < tStart) continue; const x = X(p.t); const y = Y(p.v); started ? ctx.lineTo(x, y) : (ctx.moveTo(x, y), started = true); }
    ctx.strokeStyle = '#4aa8ff'; ctx.lineWidth = 1.8; ctx.stroke();

    // last value dot
    const last = pts[pts.length - 1];
    ctx.fillStyle = '#4aa8ff';
    ctx.beginPath(); ctx.arc(X(last.t), Y(last.v), 3, 0, Math.PI * 2); ctx.fill();
  }
}
