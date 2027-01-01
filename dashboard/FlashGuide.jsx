import React from "react";
import { BookOpen, Download } from "lucide-react";
import targets from "./targets.json";
import guide from "../README-AI.md?raw";

const procedures = import.meta.glob("../docs/boards/IN*.md", {
  eager: true,
  query: "?raw",
  import: "default",
});

export function GuideDownload({ relay } = {}) {
  const text = relay ? procedures["../docs/boards/IN" + relay + ".md"] : guide;
  const file = relay ? "IN" + relay + ".md" : "README-AI.md";
  return (
    <a
      className="guideDownload"
      download={file}
      href={"data:text/markdown;charset=utf-8," + encodeURIComponent(text)}
    >
      <Download size={15} />{" "}
      {relay ? "IN" + relay + " instructions" : "AI guide"}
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
        <b>2. Use the board instructions</b>
        <p>
          Download IN{n} below. Run the write block only for a requested
          refresh. Keep power stable through restart.
        </p>
        <b>3. Verify</b>
        <p>{t.proof}</p>
        <GuideDownload relay={n} /> <GuideDownload />
      </div>
    </details>
  );
}
