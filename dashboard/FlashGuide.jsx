import React from "react";
import { BookOpen, Download } from "lucide-react";
import targets from "./targets.json";
import guide from "../README-AI.md?raw";

export function GuideDownload() {
  return (
    <a
      className="guideDownload"
      download="README-AI.md"
      href={"data:text/markdown;charset=utf-8," + encodeURIComponent(guide)}
    >
      <Download size={15} /> AI guide
    </a>
  );
}

export function FlashGuide({ channel, stats }) {
  const n = channel.channel,
    t = targets[n];
  if (
    !t ||
    channel.name !== t.model ||
    channel.pin !== t.pin ||
    stats?.relay !== "IN" + n
  )
    return <p role="status">Flash guide unavailable for this mapping.</p>;
  return (
    <details className="flashGuide" key={n}>
      <summary>
        <BookOpen size={16} /> Flash guide <span>{t.method}</span>
      </summary>
      <div>
        <p>
          PPK2 {stats.bank} · {stats.serial} · 3.30 V
        </p>
        <p>
          USB ID <code>{t.serial}</code>
        </p>
        <p>
          Image <code>{t.image}</code>
        </p>
        <b>1. Check on the Pi</b>
        <pre>python3 ~/Reflex_MCULab/scripts/bench-preflight.py {n}</pre>
        <p>Read-only. Only IN{n} should be on. Stop on any mismatch.</p>
        <b>2. Follow the AI guide</b>
        <p>
          Use shared initialization, bench setup and the IN{n} section. Keep
          power stable through restart.
        </p>
        <b>3. Verify</b>
        <p>{t.proof}</p>
        <GuideDownload />
      </div>
    </details>
  );
}
