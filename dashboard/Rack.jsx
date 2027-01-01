import React from "react";
import { links } from "./boards";
import { Cpu } from "lucide-react";

export function Kit({ name }) {
  const ix = Object.keys(links).indexOf(name);
  if (ix < 0) return <Cpu />;
  const color = links[name][3],
    h = [58, 37, 42, 52, 60, 51][ix],
    w = [90, 105, 102, 84, 93, 75][ix];
  const y = (64 - h) / 2,
    x = (110 - w) / 2,
    radio = ix >= 4,
    wide = ix === 0 || ix === 4;
  return (
    <svg viewBox="0 0 110 64" className="kitArt" aria-hidden="true">
      <g transform={`translate(${x} ${y})`}>
        <rect
          width={w}
          height={h}
          rx="4"
          fill={color}
          stroke="#a5c0d4"
          strokeWidth=".75"
        />
        {Array.from({ length: Math.floor(w / 5) - 2 }, (_, i) => (
          <g key={i} transform={`translate(${7 + 5 * i})`}>
            <path
              d={`M0 6v${4 + (i % 6)}l-4 5v${h - 24}`}
              stroke="#d2eaff"
              opacity=".23"
              strokeWidth=".6"
              fill="none"
            />
            {[3, h - 3].map((v) => (
              <circle
                key={v}
                cy={v}
                r={ix === 2 ? 1.8 : 1.45}
                fill="#101b25"
                stroke="#edc479"
                strokeWidth="1.1"
              />
            ))}
          </g>
        ))}
        <rect
          x="-4"
          y={h / 2 - 7}
          width="14"
          height="14"
          rx="2"
          fill="#c9d4db"
          stroke="#e0ebf4"
        />
        <path
          d={`M-2 ${h / 2 - 5}v10m4-10v10`}
          stroke="#647385"
          strokeWidth="2"
        />
        {wide && <rect x="35" y="7" width="6" height={h - 14} fill="#151924" />}
        {Array.from({ length: 10 }, (_, i) => (
          <path
            key={i}
            d={`M${13 + (i % 5) * 4} ${i < 5 ? 9 : h - 10}h2`}
            stroke={i % 3 ? "#c1ccd1" : "#d1a468"}
            strokeWidth="2"
          />
        ))}
        <rect
          x="18"
          y={h / 2 - 6}
          width="12"
          height="12"
          fill="#151921"
          stroke="#737e8e"
        />
        <g transform={`translate(${w * 0.64} ${h / 2})`}>
          {radio ? (
            <>
              <rect
                x="-15"
                y="-15"
                width="30"
                height="30"
                fill="#bfc4cb"
                rx="2"
              />
              <path
                d="M-11 -9h17M-11 -6h14M-11 10h9"
                stroke="#616675"
                strokeWidth="1.5"
              />
              <path
                d="M17 12V-10h4v19h4V-10"
                fill="none"
                stroke="#dcb56b"
                strokeWidth="2"
              />
            </>
          ) : (
            <>
              {[0, 90, 180, 270].map((r) => (
                <path
                  key={r}
                  transform={`rotate(${r})`}
                  d="M-8 -10h16"
                  stroke="#e1dfd2"
                  strokeWidth="4"
                  strokeDasharray="1.1 1"
                />
              ))}
              <rect
                x="-9"
                y="-9"
                width="18"
                height="18"
                rx="1.5"
                fill="#171b23"
              />
              <circle cx="-6" cy="-6" r="1" fill="#999" />
            </>
          )}
        </g>
        {ix === 2 && (
          <rect x="81" y="10" width="17" height="22" fill="#c3c9cd" />
        )}
        {ix === 1 && (
          <rect x="93" y="12" width="14" height="13" fill="#c3c9cd" />
        )}
        {wide && (
          <path
            d={`M48 10h18M48 ${h - 10}h14`}
            stroke="#e5eded"
            strokeWidth="2"
            strokeDasharray="1 1"
          />
        )}
      </g>
    </svg>
  );
}
