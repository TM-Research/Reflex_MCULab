import Profiler from "./Profiler";
import { FlashGuide } from "./FlashGuide";
import { integrate, traceCSV } from "./energy.mjs";
import baseline from "./baseline.json";
import { Kit } from "./Rack";
import { kits, description, links, serialLink } from "./boards";
import React, { useEffect, useState, useRef } from "react";
import { createRoot } from "react-dom/client";
import "@fontsource-variable/inter";
import {
  Activity,
  LayoutGrid,
  Cpu,
  ChartNoAxesColumn,
  SquarePlay,
  FlaskConical,
  Settings,
  Zap,
  Layers,
  Battery,
  Pause,
  Play,
  Maximize,
  Minimize,
  Network,
  Menu,
  RefreshCw,
  Download,
  Trash2,
  ArrowUp,
  ArrowDown,
  Power,
  Plus,
  Radio,
} from "lucide-react";
import Bench from "./Bench";
import { Trace, colors } from "./Trace";
import "./style.css";
const pages = [
  "Overview",
  "Hardware Control",
  "Power Profiler",
  "Test Automation",
  "Experiments",
  "System Settings",
];
const icons = [
  LayoutGrid,
  Cpu,
  ChartNoAxesColumn,
  SquarePlay,
  FlaskConical,
  Settings,
];
async function api(path, body) {
  const response = await fetch(
    "/api/" + path,
    body === undefined
      ? {}
      : {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify(body),
        },
  );
  const data = await response.json();
  if (!response.ok)
    throw Error(
      typeof data.detail === "string"
        ? data.detail
        : JSON.stringify(data.detail),
    );
  return data;
}
function csv(data, rate, mode, id = Date.now()) {
  const a = document.createElement("a");
  a.href = URL.createObjectURL(
    new Blob([traceCSV(data, rate, mode)], { type: "text/csv" }),
  );
  a.download = `mculab-trace-${id}.csv`;
  a.click();
  setTimeout(() => URL.revokeObjectURL(a.href), 1000);
}
function saved(key, def) {
  return JSON.parse(localStorage.getItem(key) ?? "null") ?? def;
}
const actions = [
  "Power off",
  "Power on",
  "Wait",
  "Check current ≤",
  "Check current ≥",
  ...Array.from(
    { length: 16 },
    (_, i) => "K" + (1 + (i >> 1)) + (i % 2 ? " off" : " on"),
  ),
];
const CaptureTotals = React.memo(function CaptureTotals({ values, rate }) {
  const t = integrate(values, rate);
  if (!t) return <span>Invalid capture</span>;
  return (
    <span className="captureTotals">
      <small>
        Rail · {t.state} · {t.seconds.toFixed(2)} s sampled
      </small>
      <code>
        {t.mA.toFixed(3)} mA avg ·{" "}
        {t.mJ == null
          ? "Energy unavailable"
          : t.mW.toFixed(3) + " mW avg · " + t.mJ.toFixed(3) + " mJ total"}
      </code>
    </span>
  );
});
function App() {
  const [page, go] = useState(0),
    [menu, toggle] = useState(false),
    [host, status] = useState(null),
    [ports, setPorts] = useState(null),
    [updated, time] = useState(""),
    [bench, update] = useState(null),
    [pending, lock] = useState(false),
    [target, choose] = useState(""),
    [data, show] = useState([]),
    buffer = useRef([]),
    record = useRef(null),
    last = useRef(0),
    [archives, archive] = useState([]),
    [rate, setRate] = useState(25);
  const [bank, setBank] = useState("ppk2");
  const streams = useRef({
    ppk2: { points: [], last: 0, charge: 0 },
    ppk2_b: { points: [], last: 0, charge: 0 },
  });
  const selected = useRef("ppk2");
  const ppk = bench?.[bank] || {},
    channels = bench?.relays || [],
    relayOnly = !bench?.devices?.length,
    devicesList = relayOnly
      ? channels.map((c) => ({
          id: "relay-" + c.channel,
          name: kits[c.name]?.[0] ?? c.name,
          power_channel: c.channel,
          powered: c.on,
        }))
      : bench.devices,
    device =
      devicesList.find((d) => d.id === target) ||
      devicesList.find((d) => d.powered) ||
      devicesList.find((d) => d.power_channel === 1) ||
      devicesList[0];
  const simulated =
    bench?.relay_simulated && bench?.boot_simulated && ppk.simulated;
  const mode = !bench
    ? "Offline"
    : simulated
      ? "Simulation"
      : bench.relay_simulated || bench.boot_simulated || ppk.simulated
        ? "Mixed mode"
        : "Hardware";
  const busy =
    pending ||
    !bench ||
    ![
      "idle",
      "completed",
      "failed",
      "stopped",
      "done",
      "error",
      "aborted",
    ].includes(bench.experiment.state);
  const [duration, elapsed] = useState(null);
  const [history, save] = useState(() => saved("benchCaptures", [])),
    [chosen, compare] = useState([]),
    [error, warn] = useState("");
  const [steps, edit] = useState(() =>
      saved("steps", [
        [0, 0],
        [2, 500],
        [1, 0],
        [2, 500],
        [3, 50],
      ]),
    ),
    [results, result] = useState([]);
  async function scan() {
    try {
      const [info, serial, files] = await Promise.all([
        api("host"),
        api("serial/ports"),
        api("recordings"),
      ]);
      status(info);
      setPorts(serial);
      archive(files.filter((f) => f.csv_file));
      time(new Date().toLocaleTimeString());
    } catch (e) {
      warn(e.message);
      status(null);
    }
  }
  useEffect(() => {
    scan();
    const id = setInterval(scan, 10000);
    const usb = setInterval(async () => {
      try {
        setPorts(await api("serial/ports"));
      } catch {
        setPorts(null);
      }
    }, 1500);
    return () => {
      clearInterval(id);
      clearInterval(usb);
    };
  }, []);
  useEffect(() => {
    localStorage.setItem("steps", JSON.stringify(steps));
  }, [steps]);
  const connected = useRef(false),
    complete = useRef(null);

  complete.current = finish;
  function focusBank(key) {
    if (record.current || busy || key === bank) return;
    selected.current = key;
    setBank(key);
    const feed = streams.current[key];
    buffer.current = feed.points;
    last.current = feed.last;
    setRate(feed.rate || 25);
    show(feed.points);
  }
  useEffect(() => {
    let socket,
      timer,
      closed = false;
    function reset(key) {
      const feed = streams.current[key];
      feed.points = [];
      feed.last = 0;
      feed.charge = 0;
      if (key !== selected.current) return;
      if (record.current) complete.current();
      buffer.current = [];
      show([]);
      last.current = 0;
    }
    function connect() {
      socket = new WebSocket(
        (location.protocol === "https:" ? "wss://" : "ws://") +
          location.host +
          "/ws",
      );
      socket.onclose = () => {
        if (closed) return;
        connected.current = false;
        update(null);
        reset("ppk2");
        reset("ppk2_b");
        timer = setTimeout(connect, 2000);
      };
      socket.onmessage = (event) => {
        const m = JSON.parse(event.data);
        if (m.type === "snapshot") {
          for (const key of ["ppk2", "ppk2_b"]) {
            const feed = streams.current[key],
              p = m.status[key] || {},
              previous = feed.meter;
            feed.commands =
              (key === "ppk2" ? "A" : "B") +
              ":" +
              (m.status.relays
                .filter((c) => c.on && c.channel <= 4 === (key === "ppk2"))
                .map((c) => "IN" + c.channel)
                .join("+") || "Off");
            if (
              !p.measuring ||
              [
                "port",
                "simulated",
                "mode",
                "dut_power",
                "source_voltage_mv",
              ].some((field) => previous?.[field] !== p[field])
            )
              reset(key);
            feed.meter = p;
          }
          connected.current = true;
          update(m.status);
        }
        if (m.type === "experiment")
          update((b) => b && { ...b, experiment: m.status });
        const key =
          m.type === "sample"
            ? "ppk2"
            : m.type === "sample_b"
              ? "ppk2_b"
              : null;
        if (!key || !(m.interval_s > 0)) return;
        const feed = streams.current[key];
        if (!feed.meter?.measuring) return;
        const hz = 1 / m.interval_s,
          i = m.current_ua / 1000,
          v = m.source_mv == null ? null : m.source_mv / 1000;
        feed.charge += i * m.interval_s;
        feed.last = performance.now();
        feed.rate = hz;
        const point = [
          i,
          v,
          v === null ? null : i * v,
          feed.charge,
          m.interval_s,
          feed.commands,
        ];
        feed.points = [...feed.points, point].slice(-Math.round(hz * 10));
        if (key !== selected.current) return;
        setRate(hz);
        last.current = feed.last;
        buffer.current = feed.points;
        show(buffer.current);
        if (record.current) {
          record.current.push(point);
          elapsed(record.current.length / hz);
          if (record.current.length >= 60 * hz) complete.current();
        }
      };
    }
    connect();
    return () => {
      closed = true;
      clearTimeout(timer);
      socket.close();
    };
  }, []);
  function persist(next) {
    save(next);
    try {
      localStorage.setItem("benchCaptures", JSON.stringify(next));
      warn("");
    } catch {
      warn(
        "Storage full. New captures are in memory only. Export before leaving.",
      );
    }
  }
  function finish() {
    const values = record.current;
    record.current = null;
    elapsed(null);
    if (values.length) {
      const id = Date.now();
      persist([{ id, values, rate, mode }, ...history]);
      compare([id]);
      navigate(4);
    }
  }
  function navigate(i) {
    go(i);
    toggle(false);

    window.scrollTo(0, 0);
  }
  async function execute(task, description, ask = true) {
    if (
      busy ||
      (ask &&
        !simulated &&
        !confirm(
          description + " — this may switch physical hardware. Continue?",
        ))
    )
      return;
    lock(true);
    warn("");
    try {
      await task();
    } catch (e) {
      warn(e.message);
    } finally {
      lock(false);
    }
  }
  function send(path, body = {}, label = path, key = bank) {
    const direct =
      path === "ppk2/dut" ||
      path === "ppk2/start" ||
      path === "ppk2/stop" ||
      /^relays\/\d+$/.test(path);
    return execute(
      () => api(path.replace(/^ppk2\//, key + "/"), body),
      label,
      !direct,
    );
  }
  function power(on) {
    if (relayOnly) return api("relays/" + device.power_channel, { on });
    return api("devices/" + encodeURIComponent(device.id) + "/power", { on });
  }
  function run(sequence, cycle = false) {
    execute(
      async () => {
        const rows = [],
          start = performance.now();
        if (!cycle) result([]);
        for (const [action, value] of sequence) {
          rows.push("Running");
          if (!cycle) result([...rows]);
          try {
            if (!connected.current) throw Error("Backend disconnected");
            const since = performance.now();
            if (action < 2) await power(!!action);
            if (action >= 5)
              await api("relays/" + (1 + ((action - 5) >> 1)), {
                on: action % 2 === 1,
              });
            await new Promise((resolve) =>
              setTimeout(resolve, action === 2 ? value : 180),
            );
            if (
              [3, 4].includes(action) &&
              (device.power_channel > 4 !== (bank === "ppk2_b") ||
                last.current <= since)
            )
              throw Error("No fresh current measurement");
            const current = buffer.current.at(-1)?.[0],
              pass =
                action === 3
                  ? current <= value
                  : action === 4
                    ? current >= value
                    : true;
            rows[rows.length - 1] =
              (pass ? "Pass" : "Fail") +
              " · " +
              Math.round(performance.now() - start) +
              " ms" +
              ([3, 4].includes(action)
                ? " · " + current.toFixed(2) + " mA"
                : "");
            if (!cycle) result([...rows]);
          } catch (e) {
            rows[rows.length - 1] = "Fail · " + e.message;
            if (!cycle) result([...rows]);
            throw e;
          }
        }
      },
      "Run " +
        device?.name +
        " sequence: " +
        sequence.map(([a]) => actions[a]).join(", "),
    );
  }
  const captures = chosen
    .map((id) => history.find((h) => h.id === id))
    .filter(Boolean);
  const controls = (
    <section>
      <h2>
        <Cpu />
        Relay commands
      </h2>
      <p>
        {bench?.relay_simulated ? "Simulated GPIO" : "GPIO commands"} · Contact
        feedback unavailable
      </p>
      {channels.map(({ channel, name, pin, on }) => (
        <div className="row" key={channel}>
          <div className="kitInfo">
            <strong>
              IN{channel} ·{" "}
              {kits[name]?.[0] ??
                (name === "IN" + channel ? "Unassigned" : name)}
            </strong>
            {kits[name] && <small>{description({ channel, name })}</small>}
          </div>
          <span>GPIO {pin}</span>
          <button
            aria-label={"K" + channel}
            role="switch"
            aria-checked={on}
            disabled={busy}
            onClick={() =>
              send(
                "relays/" + channel,
                { on: !on },
                name + " " + (on ? "off" : "on"),
              )
            }
          >
            <Power />
            {on ? "On" : "Off"}
          </button>
        </div>
      ))}
    </section>
  );
  const selector = (
    <label className="row">
      {relayOnly ? "Relay input" : "MCU target"}
      <select
        disabled={busy}
        value={device?.id || ""}
        onChange={(e) => {
          choose(e.target.value);
          focusBank(
            devicesList.find((d) => d.id === e.target.value)?.power_channel > 4
              ? "ppk2_b"
              : "ppk2",
          );
        }}
      >
        {devicesList.map((d) => (
          <option key={d.id} value={d.id}>
            {d.name} · K{d.power_channel}
          </option>
        ))}
      </select>
    </label>
  );
  const channel = channels.find((c) => c.channel === device?.power_channel);
  const link = serialLink(channel?.name, ports);
  const stats = baseline.find((row) => row.board === kits[channel?.name]?.[0]);
  const targetPanel = (
    <section>
      <h2>Target power</h2>
      {selector}
      {channel && links[channel.name] && (
        <div className="boardDetail">
          <Kit name={channel.name} />
          <div>
            <b>{device.name}</b>
            <small>
              {links[channel.name][0]} · IN{channel.channel} · GPIO{" "}
              {channel.pin}
            </small>
            <small className={link ? "linked" : ""}>
              {links[channel.name][2]} ·{" "}
              {ports ? link?.device || "Absent" : "Unknown"}{" "}
              {link && " · " + link.description}
            </small>
          </div>
          {stats && (
            <div>
              <code>
                {Number(stats.avg_mA).toFixed(2)} mA ·{" "}
                {Number(stats.energy_mJ).toFixed(2)} mJ
              </code>
              <small>Saved · 10 s · 01 Jan 2027</small>
              <small className="linked">Flash + serial passed</small>
            </div>
          )}
        </div>
      )}
      {channel && links[channel.name] && (
        <FlashGuide key={channel.channel} channel={channel} stats={stats} />
      )}
      <div className="toolbar">
        <button
          disabled={busy || !device}
          onClick={() =>
            execute(
              () => power(!device.powered),
              device.name + " power " + (device.powered ? "off" : "on"),
              false,
            )
          }
        >
          <Power />
          {device?.powered ? "Power off" : "Power on"}
        </button>
        <button
          disabled={busy || !device}
          onClick={() =>
            run(
              [
                [0, 0],
                [2, 1000],
                [1, 0],
              ],
              true,
            )
          }
        >
          <RefreshCw />
          Power cycle · 1 s
        </button>
      </div>
      {relayOnly ? (
        <p>
          Active-low relay commands. A serial link can remain connected while
          the target is off.
        </p>
      ) : (
        <p>
          Power on may enable PPK2 output. Verify the source setpoint first.
        </p>
      )}
    </section>
  );
  return (
    <div className={page === 0 ? "overview" : ""}>
      <aside className={menu ? "open" : ""}>
        <div className="brand">
          <Activity />
          MCU Lab
        </div>
        <nav>
          {pages.map((p, i) => {
            const Icon = icons[i];
            return (
              <button
                key={p}
                aria-current={page === i ? "page" : undefined}
                onClick={() => navigate(i)}
              >
                <Icon />
                {p}
              </button>
            );
          })}
        </nav>
        <footer>
          <strong>
            <i className={host ? "green" : ""} />
            {host?.host || "Host offline"}
          </strong>
          <small>{host?.model}</small>
          {host && (
            <small>
              {host.temp?.toFixed(1) ?? "—"} °C · {Math.floor(host.uptime / 60)}{" "}
              min uptime
            </small>
          )}
        </footer>
      </aside>
      {menu && (
        <button
          aria-label="Close navigation"
          className="shade"
          onClick={() => toggle(false)}
        />
      )}
      <main>
        {page === 0 ? (
          <Bench
            {...{
              host,
              ports,
              bench,
              mode,
              channels,
              bank,
              focusBank,
              streams,
              ppk,
              navigate,
              choose,
              toggle,
              rate,
              buffer,
              last,
              duration,
              scan,
              send,
              busy,
            }}
            recordClick={() =>
              duration === null ? ((record.current = []), elapsed(0)) : finish()
            }
            exportData={(points) => csv(points, rate, mode)}
          />
        ) : (
          <header>
            <button
              className="mobile"
              aria-label="Navigation"
              onClick={() => toggle(!menu)}
            >
              <Menu />
            </button>
            <h1>{pages[page]}</h1>
            <select
              aria-label={page === 2 ? "Recording meter" : "Meter"}
              disabled={busy || duration !== null}
              value={bank}
              onChange={(e) => focusBank(e.target.value)}
            >
              <option value="ppk2">PPK2 A</option>
              <option value="ppk2_b">PPK2 B</option>
            </select>
            <span className="sim">
              <Radio />
              {mode}
            </span>
            <button
              className="primary"
              disabled={duration === null && !data.length}
              onClick={() =>
                duration === null
                  ? ((record.current = []), elapsed(0))
                  : finish()
              }
            >
              {duration === null
                ? page === 2
                  ? "● Record " + (bank === "ppk2" ? "A" : "B")
                  : "●  Record"
                : "■ Stop " + duration.toFixed(1) + "s"}
            </button>
          </header>
        )}
        {error && <p role="alert">{error}</p>}
        {page === 2 && (
          <Profiler
            {...{ streams, bench, send, busy, bank, focusBank, duration, csv }}
          />
        )}
        {page === 1 && (
          <>
            {targetPanel}
            {controls}
          </>
        )}
        {page === 3 && (
          <section>
            <div className="toolbar">
              <h2>Test sequence</h2>
              <button
                disabled={busy}
                onClick={() => {
                  edit([...steps, [2, 500]]);
                  result([]);
                }}
              >
                <Plus />
                Step
              </button>
              <button
                className="primary"
                disabled={
                  busy ||
                  !device ||
                  !steps.length ||
                  steps.some(
                    ([a, v]) =>
                      [2, 3, 4].includes(a) && (v === "" || v < 0 || v > 60000),
                  )
                }
                onClick={() => run(steps)}
              >
                <Play />
                Run
              </button>
            </div>
            {selector}
            <p>
              Keep this tab open throughout execution.{" "}
              {!relayOnly && "Power steps can enable PPK2 output."}
            </p>
            {steps.map(([a, v], i) => {
              function change(fn) {
                let copy = steps.slice();
                fn(copy);
                edit(copy);
                result([]);
              }
              return (
                <fieldset disabled={busy} key={i} className="row">
                  <b>{i + 1}</b>
                  <select
                    aria-label="Action"
                    value={a}
                    onChange={(e) =>
                      change(
                        (c) =>
                          (c[i] = [
                            +e.target.value,
                            +e.target.value === 2 ? 500 : 15,
                          ]),
                      )
                    }
                  >
                    {actions.map((s, k) => (
                      <option key={s} value={k}>
                        {s}
                      </option>
                    ))}
                  </select>
                  {[2, 3, 4].includes(a) && (
                    <label>
                      <input
                        aria-label="Value"
                        type="number"
                        min="0"
                        max="60000"
                        value={v}
                        onChange={(e) =>
                          change(
                            (c) =>
                              (c[i] = [
                                a,
                                e.target.value === "" ? "" : +e.target.value,
                              ]),
                          )
                        }
                      />{" "}
                      {a === 2 ? "ms" : "mA"}
                    </label>
                  )}
                  <span
                    className={results[i]?.startsWith("Fail") ? "red" : "pass"}
                  >
                    {results[i]}
                  </span>
                  {[-1, 1].map((d) => (
                    <button
                      key={d}
                      disabled={!steps[i + d]}
                      aria-label={d < 0 ? "Move up" : "Move down"}
                      onClick={() =>
                        change((c) => c.splice(i + d, 0, ...c.splice(i, 1)))
                      }
                    >
                      {d < 0 ? <ArrowUp /> : <ArrowDown />}
                    </button>
                  ))}
                  <button
                    aria-label="Remove step"
                    onClick={() => change((c) => c.splice(i, 1))}
                  >
                    <Trash2 />
                  </button>
                </fieldset>
              );
            })}
          </section>
        )}
        {page === 4 && (
          <section>
            <h2>Recorded experiments</h2>
            {archives.map((f) => (
              <div className="row" key={f.run_id}>
                {f.name} · {f.state} · {f.samples} samples{" "}
                <a
                  href={
                    "/api/recordings/" +
                    encodeURIComponent(f.csv_file) +
                    "/download"
                  }
                >
                  Server CSV
                </a>
              </div>
            ))}
            <p>
              {history.length
                ? "Select up to two captures to compare current (mA) from start."
                : "Press Record, then Stop to save a capture in this browser."}
            </p>
            {captures.length > 0 && (
              <div className="chart">
                <Trace
                  sets={captures.map((h) => h.values)}
                  seconds={Math.max(
                    ...captures.map((h) => (h.values.length - 1) / h.rate),
                  )}
                  rates={captures.map((h) => h.rate)}
                />
              </div>
            )}
            {history.map(({ id, values, rate, mode }) => (
              <div key={id} className="row">
                <label style={{ color: colors[chosen.indexOf(id)] }}>
                  <input
                    type="checkbox"
                    checked={chosen.includes(id)}
                    disabled={!chosen.includes(id) && chosen.length === 2}
                    onChange={(e) =>
                      compare(
                        e.target.checked
                          ? [...chosen, id]
                          : chosen.filter((x) => x !== id),
                      )
                    }
                  />{" "}
                  {new Date(id).toLocaleString()} · {mode}
                </label>
                <CaptureTotals values={values} rate={rate} />
                <button onClick={() => csv(values, rate, mode, id)}>CSV</button>
                <button
                  aria-label="Delete recording"
                  onClick={() => {
                    if (confirm("Delete this capture?")) {
                      persist(history.filter((x) => x.id !== id));
                      compare(chosen.filter((x) => x !== id));
                    }
                  }}
                >
                  <Trash2 />
                </button>
              </div>
            ))}
          </section>
        )}
        {page === 5 && (
          <>
            <section>
              <div className="toolbar">
                <h2>Host diagnostics · read only</h2>
                <button onClick={scan}>
                  <RefreshCw />
                  Discover
                </button>
              </div>
              <p>
                {host
                  ? host.model +
                    " · " +
                    host.host +
                    " · " +
                    (host.temp ?? "—") +
                    " °C"
                  : "Host unavailable"}{" "}
                · {updated}
              </p>
              <p>
                USB devices · {host?.usb?.join(", ") ?? "Discovery unavailable"}
                {host?.usb?.length === 0 ? "None detected" : ""}
              </p>
              <p>GPIO levels do not verify relay contacts.</p>
            </section>
            <section>
              <label className="row">
                USB serial
                <select
                  aria-label="Assign PPK2 serial"
                  value={ppk.binding?.split("_").at(-1)?.split("-")[0] || ""}
                  disabled={busy || ppk.connected || channels.some((c) => c.on)}
                  onChange={(e) =>
                    send(
                      "ppk2/assign?bank=" +
                        (bank === "ppk2" ? "A" : "B") +
                        "&serial=" +
                        encodeURIComponent(e.target.value),
                      {},
                      "Assign PPK2",
                    )
                  }
                >
                  <option value="">Unassigned</option>
                  {[
                    ...new Set(
                      [
                        ...(host?.meter_usb || []),
                        ppk.binding?.split("_").at(-1)?.split("-")[0],
                      ].filter(Boolean),
                    ),
                  ].map((serial) => (
                    <option key={serial} value={serial}>
                      {serial}
                    </option>
                  ))}
                </select>
              </label>
              <h2>Nordic PPK2 {bank === "ppk2" ? "A" : "B"}</h2>
              <p>
                {ppk.connected ? ppk.port : "Disconnected"} · {ppk.mode} ·{" "}
                {ppk.source_voltage_mv} mV · DUT command{" "}
                {ppk.dut_power ? "on" : "off"}
              </p>
              <div className="toolbar">
                <button
                  disabled={busy || ppk.measuring || ppk.dut_power}
                  onClick={() =>
                    send("ppk2/" + (ppk.connected ? "disconnect" : "connect"))
                  }
                >
                  {ppk.connected ? "Disconnect" : "Connect"}
                </button>
                <button
                  disabled={busy || !ppk.connected || ppk.mode !== "source"}
                  onClick={() =>
                    send(
                      "ppk2/dut",
                      { on: !ppk.dut_power },
                      "Turn DUT " + (ppk.dut_power ? "off" : "on"),
                    )
                  }
                >
                  Turn DUT {ppk.dut_power ? "off" : "on"}
                </button>
              </div>
              <form
                key={ppk.mode + ppk.source_voltage_mv}
                className="row"
                onSubmit={(e) => {
                  e.preventDefault();
                  const f = new FormData(e.currentTarget);
                  send(
                    "ppk2/config",
                    {
                      mode: f.get("mode"),
                      source_voltage_mv: Number(f.get("mv")),
                    },
                    "Apply " + f.get("mode") + " " + f.get("mv") + " mV",
                  );
                }}
              >
                <select
                  aria-label="PPK2 mode"
                  name="mode"
                  defaultValue={ppk.mode}
                >
                  <option value="source">Source</option>
                  <option value="ampere">Ampere</option>
                </select>
                <label>
                  <input
                    name="mv"
                    required
                    type="number"
                    min="800"
                    max="5000"
                    defaultValue={ppk.source_voltage_mv}
                  />{" "}
                  mV
                </label>
                <button
                  disabled={
                    busy ||
                    !ppk.connected ||
                    ppk.measuring ||
                    ppk.dut_power ||
                    ppk.binding != null
                  }
                >
                  Apply
                </button>
              </form>
            </section>
            <section>
              <h2>GPIO mapping · read only</h2>
              {channels.map((c) => (
                <div className="row" key={c.channel}>
                  <strong>
                    IN{c.channel} · GPIO {c.pin}
                  </strong>
                  <span>{description(c)}</span>
                </div>
              ))}
              <p>
                Serial ports ·{" "}
                {(ports || []).map((p) => p.device).join(", ") ||
                  "None detected"}
              </p>
              <a href="/index.html">Classic console · Device setup and jobs</a>
            </section>
          </>
        )}
      </main>
    </div>
  );
}
createRoot(document.querySelector("#root")).render(<App />);
