import React from "react";
export default function Board({ n }) {
  let w = [142, 112, 148, 125][n];
  function repeat(count, fn) {
    return Array.from({ length: count }, (_, i) => <g key={i}>{fn(i)}</g>);
  }
  function pins(x, y, k) {
    return (
      <g transform={`translate(${x},${y})`}>
        <rect width={k * 4} height="9" fill="#12191c" />
        {repeat(k, (i) => (
          <path
            d={`M${i * 4 + 2} 2v1.5m0 2v1.5`}
            stroke="#e5c68b"
            strokeWidth="1.5"
          />
        ))}
      </g>
    );
  }
  function chip(x, y, s) {
    return (
      <g transform={`translate(${x},${y})`}>
        {repeat(4, (i) => (
          <g transform={`rotate(${90 * i} ${s / 2} ${s / 2})`}>
            {repeat(10, (j) => (
              <path stroke="#ccc" d={`M${(s * (j + 0.5)) / 10} -2v3`} />
            ))}
          </g>
        ))}
        <rect width={s} height={s} rx="1" fill="#202328" stroke="#454647" />
        <circle cx="3" cy="3" r=".9" fill="#888" />
      </g>
    );
  }
  return (
    <svg className="pcb" viewBox="-4 -2 156 96" aria-hidden="true">
      <g transform={`translate(${(148 - w) / 2},1)`}>
        <defs>
          <linearGradient id={"metal" + n} x2="0" y2="1">
            <stop stopColor="#aaa" />
            <stop offset=".48" stopColor="#eee" />
            <stop offset="1" stopColor="#888" />
          </linearGradient>
        </defs>
        <rect
          width={w}
          height="90"
          rx="6"
          fill={["#17784a", "#103c7b", "#075492", "#a51e30"][n]}
          stroke="#ffffff88"
        />
        {repeat(28, (i) => (
          <path
            stroke="#fff"
            opacity=".11"
            strokeWidth=".6"
            fill="none"
            d={`M${9 + i * 3} 14v${(i % 8) + 7}l-8 8v28l14 14h12`}
          />
        ))}
        {repeat(4, (i) => (
          <circle
            cx={i % 2 ? w - 7 : 7}
            cy={i < 2 ? 7 : 83}
            r="4"
            fill="#202425"
            stroke="#efc356"
            strokeWidth="2"
          />
        ))}
        {repeat(44, (i) => (
          <g
            transform={`translate(${10 + ((i * 39) % (w - 23))},${16 + ((i * 17) % 57)})`}
          >
            <rect width="5" height="2" fill="#ddd" />
            <rect
              x="1"
              width="3"
              height="2"
              fill={i % 2 ? "#c09566" : "#252323"}
            />
          </g>
        ))}
        <g fill={`url(#metal${n})`} stroke="#222" strokeWidth=".6">
          {n === 0 ? (
            <>
              {pins(15, 2, 20)}
              {chip(76, 27, 19)}
              <rect x="36" y="26" width="27" height="27" />
              {repeat(3, (i) => (
                <rect x="113" y={4 + i * 28} width="31" height="23" rx="1" />
              ))}
              {repeat(3, (i) => (
                <rect x={14 + i * 27} y="78" width="15" height="13" />
              ))}
            </>
          ) : n === 1 ? (
            repeat(8, (i) => (
              <g
                transform={`translate(${6 + (i % 4) * 26},${6 + Math.floor(i / 4) * 40}) scale(1 .78)`}
              >
                <rect width="22" height="12" fill="#2389d8" />
                <circle cx="6" cy="6" r="4" />
                <circle cx="16" cy="6" r="4" />
                <rect y="18" width="22" height="30" rx="2" fill="#0875d6" />
                <text
                  x="11"
                  y="35"
                  fontSize="7"
                  stroke="none"
                  fill="white"
                  textAnchor="middle"
                >
                  K{i + 1}
                </text>
              </g>
            ))
          ) : (
            <>
              <rect x="-3" y="37" width="18" height="17" />
              {chip(35, 34, 23)}
              {n === 2 ? (
                repeat(4, (i) => (
                  <rect
                    x="133"
                    y={18 + 14 * i}
                    width="15"
                    height="13"
                    fill={i === 1 ? "#de4343" : "#182331"}
                  />
                ))
              ) : (
                <>
                  {pins(17, 2, 12)}
                  {pins(32, 78, 16)}
                  {chip(94, 41, 12)}
                </>
              )}
            </>
          )}
        </g>
        <g fill="white" fontWeight="bold" fontSize="8">
          {n === 2 ? (
            <>
              <rect x="63" y="13" width="61" height="60" fill="#075492" />
              <text x="72" y="27">
                NORDIC
              </text>
              <text x="72" y="51" fontSize="16">
                PPK2
              </text>
            </>
          ) : n === 3 ? (
            <text x="68" y="22">
              TI LaunchPad
            </text>
          ) : null}
        </g>
      </g>
    </svg>
  );
}
