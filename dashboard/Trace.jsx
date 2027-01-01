import React, { useRef, useLayoutEffect, useState } from "react";
export const colors = ["#27e2de", "#b387ff", "#ffae44", "#3eaaff"];
export function Trace({
  sets,
  metric = 0,
  mini = false,
  seconds,
  rates,
  tone,
}) {
  const ref = useRef(),
    [cursor, set] = useState(null);
  useLayoutEffect(() => {
    const c = ref.current;
    function draw() {
      const W = c.clientWidth,
        H = c.clientHeight,
        r = devicePixelRatio;
      c.width = W * r;
      c.height = H * r;
      const ctx = c.getContext("2d");
      ctx.scale(r, r);
      const left = mini ? 0 : 45,
        top = mini ? 3 : 10,
        w = W - left - (mini ? 0 : 22),
        h = H - top - (mini ? 3 : 32);
      let min = Infinity,
        max = -Infinity;
      for (const data of sets)
        for (const p of data) {
          min = Math.min(min, p[metric]);
          max = Math.max(max, p[metric]);
        }
      if (!mini && metric !== 1) min = Math.min(min, 0);
      const pad = Math.max(0.001, (max - min) * 0.08);
      if (mini || metric === 1) min -= pad;
      max = max + pad;
      const length = Math.max(...sets.map((s) => s.length), 2);
      const x = (i, k) =>
          left +
          (i * w) /
            (rates && k !== undefined
              ? Math.max(1, rates[k] * seconds)
              : length - 1),
        y = (v) => top + (h * (max - v)) / (max - min);
      function line(a, b, d, e) {
        ctx.beginPath();
        ctx.moveTo(a, b);
        ctx.lineTo(d, e);
        ctx.stroke();
      }
      ctx.font = "11px monospace";
      ctx.fillStyle = "#abb7c4";
      if (!mini) {
        ctx.textAlign = "right";
        for (let i = 0; i <= 6; i++) {
          const pos = top + (i * h) / 6;
          ctx.strokeStyle = "#2b323b";
          line(left, pos, left + w, pos);
          ctx.fillText(
            (max - (i * (max - min)) / 6).toFixed(
              metric === 1 || max - min < 0.1 ? 3 : max < 6 ? 2 : 1,
            ),
            left - 9,
            pos + 4,
          );
        }
        const steps = w < 470 ? 4 : 10;
        ctx.textAlign = "center";
        for (let i = 0; i <= steps * 5; i++) {
          const pos = left + (w * i) / (steps * 5);
          ctx.strokeStyle = i % 5 ? "#1c232b" : "#303741";
          line(pos, top, pos, top + h);
          if (i % 5 === 0)
            ctx.fillText(
              +((seconds * i) / (steps * 5)).toFixed(2) + "s",
              pos,
              top + h + 21,
            );
        }
      }
      sets.forEach((data, k) => {
        const color = tone ?? colors[(metric + k) % 4];
        ctx.beginPath();
        data.forEach((p, i) => ctx.lineTo(x(i, k), y(p[metric])));
        ctx.strokeStyle = color;
        ctx.lineWidth = mini ? 1.4 : 1.25;
        ctx.stroke();
        ctx.lineTo(x(data.length - 1, k), top + h);
        ctx.lineTo(left, top + h);
        ctx.closePath();
        const g = ctx.createLinearGradient(0, 0, 0, H);
        g.addColorStop(0, color + "36");
        g.addColorStop(1, color + "03");
        ctx.fillStyle = g;
        ctx.fill();
      });
      if (cursor !== null && !mini) {
        const i = Math.round(
          Math.min(1, Math.max(0, (cursor - left) / w)) * (length - 1),
        );
        ctx.strokeStyle = "#9da9b4";
        line(x(i), top, x(i), top + h);
        const label =
          ((seconds * i) / (length - 1)).toFixed(2) +
          "s  " +
          sets
            .map(
              (s, k) =>
                s[
                  rates
                    ? Math.round((i * seconds * rates[k]) / (length - 1))
                    : i
                ]?.[metric].toFixed(3) ?? "—",
            )
            .join(" / ");
        ctx.textAlign = "left";
        const size = ctx.measureText(label).width + 18,
          a = Math.min(x(i), W - size);
        ctx.fillStyle = "#313b48";
        ctx.fillRect(a, 11, size, 26);
        ctx.fillStyle = "white";
        ctx.fillText(label, a + 9, 28);
      }
    }
    draw();
    const observer = new ResizeObserver(draw);
    observer.observe(c);
    return () => observer.disconnect();
  }, [sets, metric, cursor, seconds, rates, tone]);
  return (
    <canvas
      ref={ref}
      aria-hidden={mini}
      aria-label={
        mini
          ? undefined
          : "Measurement over time. Numeric statistics in measurement cards."
      }
      onPointerMove={mini ? undefined : (e) => set(e.nativeEvent.offsetX)}
      onPointerLeave={() => set(null)}
    />
  );
}
