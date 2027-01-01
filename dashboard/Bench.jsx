import { GuideDownload } from "./FlashGuide";
import React, { useEffect, useState } from "react";
import {
  Activity,
  Menu,
  Settings,
  Power,
  Usb,
  ChevronRight,
  ScanLine,
  CircleDot,
  Square,
  Play,
  Download,
  Clock3,
  ChartNoAxesColumn,
  Radio,
} from "lucide-react";
import { Kit } from "./Rack";
import Board from "./Board";
import { serialLink, description, shortName, links } from "./boards";
import { useLevels } from "./useLevels";
import { Trace } from "./Trace";
import baseline from "./baseline.json";
import "./bench.css";
import "./rack.css";
const banks = ["ppk2", "ppk2_b"];
const letter = (k) => (k === "ppk2" ? "A" : "B");
function Bank({
  k,
  bench,
  channels,
  ports,
  levels,
  busy,
  streams,
  navigate,
  choose,
  focusBank,
  send,
  bank,
  duration,
  host,
  now,
}) {
  const name = letter(k),
    p = bench?.[k] || {},
    feed = streams.current[k];
  const fresh =
    p.measuring && feed.last && performance.now() - feed.last < 1800;
  const points = fresh ? feed.points : [],
    latest = points.at(-1);
  const serial = p.binding?.split("_").at(-1)?.split("-")[0];
  const plugged = serial && host?.meter_usb?.includes(serial);
  const active = bank === k;
  const locked = busy || (!active && duration != null);
  const cmd = (op, body = {}) =>
    send("ppk2/" + op, body, "PPK2 " + name + " · " + op, k);
  const rows = channels
    .filter((c) => c.channel <= 4 === (k === "ppk2"))
    .sort(
      (a, b) =>
        Number(!links[a.name]) - Number(!links[b.name]) ||
        a.channel - b.channel,
    );
  const targets = rows.filter((c) => links[c.name]);
  const reading = (v, u) => (Number.isFinite(v) ? v.toFixed(3) + " " + u : "—");
  const [showSaved, save] = useState(false);
  const history = baseline.filter((r) =>
    targets.some((c) => shortName(c) === r.board),
  );
  return (
    <section
      className={"meterPanel " + (active ? "selected " : "") + name}
      aria-label={"PPK2 " + name}
    >
      <div className="meterTop">
        <button
          className="meterName"
          aria-pressed={active}
          disabled={locked}
          onClick={() => focusBank(k)}
        >
          <Board n={2} />
          <div>
            <b>PPK2 {name}</b>
            <small>
              {name === "A" ? "IN1–4" : "IN5–8"} · {serial || "Unassigned"}
            </small>
          </div>
        </button>
        {!p.connected ? (
          <button
            className="connect"
            disabled={locked}
            onClick={() => {
              if (serial && plugged) cmd("connect");
              else {
                focusBank(k);
                navigate(5);
              }
            }}
          >
            {serial ? (plugged ? "Connect" : "Offline") : "Assign"}
            <ChevronRight />
          </button>
        ) : (
          <>
            <button
              className="sampleToggle"
              aria-label={
                (p.measuring ? "Stop" : "Start") + " sampling " + name
              }
              title={p.measuring ? "Stop sampling" : "Start sampling"}
              disabled={busy}
              onClick={() => cmd(p.measuring ? "stop" : "start")}
            >
              {p.measuring ? <Square /> : <Play />}
            </button>
            <button
              className="output"
              aria-label={"Output " + name + (p.dut_power ? " ON" : " OFF")}
              aria-pressed={!!p.dut_power}
              disabled={busy || p.mode !== "source"}
              onClick={() => cmd("dut", { on: !p.dut_power })}
            >
              <Power />
              {p.dut_power ? "ON" : "OFF"}
            </button>
          </>
        )}
      </div>
      <div className="summaryLine">
        <div>
          <small>Setpoint</small>
          <code>
            {p.source_voltage_mv
              ? (p.source_voltage_mv / 1000).toFixed(2) + " V"
              : "—"}
          </code>
        </div>
        <div>
          <small>Current</small>
          <code>{reading(latest?.[0], "mA")}</code>
        </div>
        <div>
          <small>Power</small>
          <code>{reading(latest?.[2], "mW")}</code>
        </div>
      </div>
      <div className="boardRows">
        {rows.map((c) => {
          const meta = links[c.name],
            link = serialLink(c.name, ports),
            level = levels[c.pin];
          return (
            <div
              key={c.channel}
              className={
                "channel " + (meta ? "" : "spare ") + (c.on ? "isOn" : "")
              }
            >
              <span className="wire" aria-hidden="true" />
              <div className="chName">
                <b>IN{c.channel}</b>
                <small
                  className={level === c.on ? "errorPin" : ""}
                  title={
                    "GPIO " +
                    c.pin +
                    " · " +
                    (level == null ? "Unknown" : level ? "HIGH" : "LOW")
                  }
                >
                  GPIO {c.pin}
                  {level == null ? "" : level ? " ↑" : " ↓"}
                </small>
              </div>
              {meta ? (
                <button
                  className="boardLink"
                  disabled={locked}
                  title={description(c)}
                  onClick={() => {
                    focusBank(k);
                    choose(
                      bench.devices?.find((d) => d.power_channel === c.channel)
                        ?.id || "relay-" + c.channel,
                    );
                    navigate(1);
                  }}
                >
                  <Kit name={c.name} />
                  <b>{shortName(c)}</b>
                  <small
                    className={link ? "linked" : ""}
                    title={link?.description || meta[2]}
                  >
                    <Usb />
                    {link
                      ? link.device.split("/").at(-1)
                      : ports
                        ? "Absent"
                        : "—"}
                  </small>
                </button>
              ) : (
                <small className="vacant">
                  {shortName(c) === "—" ? "Empty" : shortName(c)}
                </small>
              )}
              <button
                className="relayKey"
                role="switch"
                aria-checked={c.on}
                aria-label={`IN${c.channel} · ${shortName(c)}`}
                disabled={busy}
                onClick={() => send("relays/" + c.channel, { on: !c.on })}
              >
                <span />
                {c.on ? "ON" : "OFF"}
              </button>
            </div>
          );
        })}
      </div>
      <div className="bankTrace">
        <div className="traceHeader">
          <button
            disabled={!fresh}
            aria-pressed={!!fresh && !showSaved}
            onClick={() => save(false)}
          >
            <Activity />
            Live
          </button>
          <button aria-pressed={!fresh || showSaved} onClick={() => save(true)}>
            Saved · mA
          </button>
          <button
            disabled={locked}
            aria-label={"Profiler " + name}
            onClick={() => {
              focusBank(k);
              navigate(2);
            }}
          >
            <ChartNoAxesColumn />
            Profiler
            <ChevronRight />
          </button>
        </div>
        {fresh && !showSaved ? (
          <div className="wave">
            <Trace sets={[points]} seconds={(points.length - 1) / feed.rate} />
          </div>
        ) : (
          <div className="historyBars">
            {history.map((r) => (
              <div key={r.board} title={r.result + " · " + r.energy_mJ + " mJ"}>
                <small>{r.board}</small>
                <div>
                  <span
                    style={{
                      width:
                        (100 * r.avg_mA) /
                          Math.max(...baseline.map((b) => b.avg_mA)) +
                        "%",
                    }}
                  />
                </div>
                <code>{Number(r.avg_mA).toFixed(2)}</code>
              </div>
            ))}
          </div>
        )}
      </div>
    </section>
  );
}
export default function Bench(props) {
  const {
    bench,
    mode,
    host,
    channels,
    toggle,
    navigate,
    scan,
    recordClick,
    exportData,
    streams,
    bank,
    duration,
    busy,
  } = props;
  const [now, clock] = useState(new Date()),
    [scanning, scanningNow] = useState(false);
  useEffect(() => {
    const t = setInterval(() => clock(new Date()), 400);
    return () => clearInterval(t);
  }, []);
  const levels = useLevels(bench?.relay_simulated === false);
  const feed = streams.current[bank],
    live =
      !!bench?.[bank]?.measuring &&
      performance.now() - feed.last < 1800 &&
      !!feed.points.length;
  const count = host?.meter_usb?.length;
  return (
    <>
      <header className="mast">
        <button aria-label="Navigation" onClick={() => toggle(true)}>
          <Menu />
        </button>
        <h1>
          <Activity />
          MCU Lab
        </h1>
        <div className="tabs">
          {[
            "Overview",
            "Hardware",
            "Profiler",
            "Automation",
            "Experiments",
          ].map((label, i) => (
            <button
              key={i}
              aria-current={i === 0 ? "page" : undefined}
              onClick={() => navigate(i)}
            >
              {label}
            </button>
          ))}
        </div>
        <strong className={"signal " + (count === 2 ? "online" : "")}>
          <i />
          {mode === "Hardware" ? (count ?? "—") + " / 2 PPK2" : mode}
        </strong>
        <time>
          <Clock3 />
          {now.toLocaleTimeString("en-GB")}
        </time>
        <button aria-label="System Settings" onClick={() => navigate(5)}>
          <Settings />
        </button>
      </header>
      <div className="pair">
        {banks.map((k) => (
          <Bank key={k} k={k} {...props} levels={levels} now={now} />
        ))}
      </div>
      <section className="bottomLine">
        <span>
          <Radio />
          {host?.model?.split(" Model")[0] || "Host offline"}
        </span>
        <small>Switches · relay commands</small>
        <GuideDownload />
        <button
          disabled={scanning}
          onClick={async () => {
            scanningNow(true);
            await scan();
            setTimeout(() => scanningNow(false), 600);
          }}
        >
          <ScanLine />
          {scanning ? "…" : "Scan"}
        </button>
        <button disabled={duration == null && !live} onClick={recordClick}>
          {duration == null ? <CircleDot /> : <Square />}
          {duration == null
            ? "Record " + letter(bank)
            : "Stop " + duration.toFixed(1) + "s"}
        </button>
        <button disabled={!live} onClick={() => exportData(feed.points)}>
          <Download />
          CSV {letter(bank)}
        </button>
      </section>
    </>
  );
}
