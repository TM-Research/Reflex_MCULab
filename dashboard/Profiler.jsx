import React, { useState, useEffect } from "react";
import { Download, Pause, Play, Maximize, Minimize } from "lucide-react";
import { Trace } from "./Trace";
import "./profiler.css";
const metrics = ["Current", "Setpoint", "Est. power", "Charge"];
function Panel({
  id,
  streams,
  bench,
  send,
  busy,
  bank,
  focusBank,
  duration,
  csv,
}) {
  const [seconds, setSeconds] = useState(10),
    [metric, setMetric] = useState(0),
    [hold, freeze] = useState(null),
    [large, expand] = useState(false);
  const a = id === "ppk2",
    name = a ? "A" : "B",
    selected = id === bank,
    p = bench?.[id] || {},
    feed = streams.current[id];
  const live =
    p.connected &&
    p.measuring &&
    feed.points.length &&
    performance.now() - feed.last < 1800;
  const source = hold || feed,
    rate = source.rate || 25,
    view = hold || live ? source.points.slice(-Math.round(seconds * rate)) : [];
  const scales = ["mA", "V", "mW", "mC"].map((unit, i) =>
    i !== 1 &&
    view.length &&
    view.every((row) => Number.isFinite(row[i]) && Math.abs(row[i]) < 1)
      ? 1000
      : 1,
  );
  const units = ["mA", "V", "mW", "mC"].map((u, i) =>
    scales[i] === 1000 ? u.replace("m", "µ") : u,
  );
  const data = view.map((row) =>
    row.slice(0, 4).map((x, i) => (x == null ? null : x * scales[i])),
  );
  const values = data.map((row) => row[metric]).filter(Number.isFinite);
  const mode = p.simulated
    ? "Simulation"
    : bench?.relay_simulated || bench?.boot_simulated
      ? "Mixed mode"
      : "Hardware";
  const status = !bench
    ? "Offline"
    : !p.connected
      ? "Disconnected"
      : !p.measuring
        ? "Stopped"
        : live
          ? "Live"
          : "Waiting";
  const serial = (p.binding || p.port || "").split("_").at(-1).split("-")[0];
  const active = bench?.relays
    .filter((r) => r.on && r.channel <= 4 === a)
    .map((r) => "IN" + r.channel)
    .join(" + ");
  useEffect(() => {
    if (!large) return;
    const close = (e) => {
      if (e.key === "Escape") expand(false);
    };
    window.addEventListener("keydown", close);
    return () => window.removeEventListener("keydown", close);
  }, [large]);
  const color = a ? "#56bcff" : "#bd99ff";
  return (
    <section
      aria-label={"PPK2 " + name}
      className={
        "profPanel" + (selected ? " chosen" : "") + (large ? " large" : "")
      }
      style={{ "--tone": color }}
    >
      <div className="profHead">
        <button
          className="profName"
          aria-pressed={selected}
          disabled={duration !== null || busy}
          onClick={() => focusBank(id)}
          title="Select recording meter"
        >
          PPK2 {name}
        </button>
        <span>{a ? "IN1–4" : "IN5–8"}</span>
        <span className={status === "Live" ? "streaming" : ""}>
          {p.simulated ? "Sim · " : ""}
          {status}
        </span>
        <button
          aria-label={(large ? "Restore " : "Expand ") + name}
          onClick={() => expand(!large)}
        >
          {large ? <Minimize /> : <Maximize />}
        </button>
      </div>
      <div className="profMeta">
        <code>{serial || "Unassigned"}</code>
        <span>{bench ? active || "Relays off" : "—"}</span>
      </div>
      <div className="profMetrics">
        {metrics.map((m, i) => (
          <button
            key={m}
            aria-pressed={metric === i}
            onClick={() => setMetric(i)}
          >
            {m}
            <code>
              {data.at(-1)?.[i]?.toFixed(i === 3 ? 2 : 3) ?? "—"}{" "}
              <small>{units[i]}</small>
            </code>
          </button>
        ))}
      </div>
      <div className="profTools">
        <h2>
          {hold ? "Paused · " : ""}
          {metrics[metric]} · {units[metric]}
        </h2>
        <select
          aria-label={"Time window " + name}
          value={seconds}
          onChange={(e) => setSeconds(+e.target.value)}
        >
          {[1, 2, 5, 10].map((s) => (
            <option key={s} value={s}>
              {s} s
            </option>
          ))}
        </select>
        <button
          aria-label={(hold ? "Resume " : "Pause ") + name}
          disabled={!hold && !live}
          onClick={() =>
            freeze(hold ? null : { points: feed.points, rate, mode })
          }
        >
          {hold ? <Play /> : <Pause />}
        </button>
      </div>
      <div className="chart">
        {values.length && values.length === data.length ? (
          <Trace
            sets={[data]}
            seconds={(data.length - 1) / rate}
            metric={metric}
            tone={color}
          />
        ) : (
          <div className="empty">
            {data.length
              ? "Metric unavailable"
              : status === "Waiting"
                ? "Waiting for samples"
                : status}
          </div>
        )}
      </div>
      <div className="profStats">
        {["Min", "Avg", "Max"].map((label, i) => (
          <span key={label}>
            {label}
            <code>
              {values.length
                ? [
                    Math.min(...values),
                    values.reduce((s, x) => s + x, 0) / values.length,
                    Math.max(...values),
                  ][i].toFixed(3)
                : "—"}
            </code>
          </span>
        ))}
      </div>
      <div className="profFoot">
        <button
          disabled={
            busy ||
            (!p.connected && !p.binding) ||
            (duration !== null && selected)
          }
          onClick={() =>
            send(
              !p.connected
                ? "ppk2/connect"
                : p.measuring
                  ? "ppk2/stop"
                  : "ppk2/start",
              {},
              "PPK2 " + name,
              id,
            )
          }
        >
          {!p.connected
            ? "Connect"
            : p.measuring
              ? "Stop sampling"
              : "Start sampling"}
        </button>
        <button
          disabled={!view.length}
          onClick={() =>
            csv(view, rate, hold?.mode || mode, name + "-" + Date.now())
          }
        >
          <Download /> CSV {name}
        </button>
      </div>
    </section>
  );
}
export default function Profiler(props) {
  const [, tick] = useState(0);
  useEffect(() => {
    const timer = setInterval(() => tick((t) => t + 1), 100);
    return () => clearInterval(timer);
  }, []);
  return (
    <div className="profPair">
      {["ppk2", "ppk2_b"].map((id) => (
        <Panel key={id} id={id} {...props} />
      ))}
    </div>
  );
}
