<template>
  <svg viewBox="0 0 640 480" fill="none" aria-hidden="true" class="workflow">
    <defs>
      <pattern id="rf-grid" width="64" height="37" patternUnits="userSpaceOnUse" y="4.5">
        <path d="M0 0 64 37M64 0 0 37" stroke="var(--grid)" stroke-width=".8" />
      </pattern>
      <radialGradient id="rf-fade">
        <stop offset=".42" stop-color="white" />
        <stop offset="1" stop-color="white" stop-opacity="0" />
      </radialGradient>
      <mask id="rf-field">
        <ellipse cx="320" cy="265" rx="335" ry="226" fill="url(#rf-fade)" />
      </mask>
      <linearGradient id="rf-top" x2=".85" y2="1">
        <stop stop-color="var(--surface)" />
        <stop offset="1" stop-color="var(--face)" />
      </linearGradient>
      <linearGradient id="rf-side">
        <stop stop-color="var(--edge)" />
        <stop offset=".47" stop-color="var(--rim)" />
        <stop offset=".55" stop-color="var(--shade)" />
        <stop offset="1" stop-color="var(--edge)" />
      </linearGradient>
      <linearGradient id="rf-hot" x1=".13" x2=".85" y2=".94">
        <stop stop-color="#ffad5a" />
        <stop offset=".48" stop-color="#ff802c" />
        <stop offset="1" stop-color="#f25812" />
      </linearGradient>
      <linearGradient id="rf-amber">
        <stop stop-color="#ed590b" />
        <stop offset=".46" stop-color="#fa731b" />
        <stop offset=".53" stop-color="#df4306" />
        <stop offset="1" stop-color="#ad3209" />
      </linearGradient>
      <linearGradient id="rf-metal">
        <stop stop-color="#c3cdda" />
        <stop offset=".28" stop-color="#edf2f8" />
        <stop offset=".67" stop-color="#b2bfd1" />
        <stop offset="1" stop-color="#828fa6" />
      </linearGradient>
      <filter id="rf-soft" x="-50%" y="-80%" width="200%" height="260%">
        <feGaussianBlur stdDeviation="8" />
      </filter>
      <path id="rf-lid" d="M-54-5  -9-31Q0-36 9-31L54-5Q63 0 54 5L9 31Q0 36-9 31L-54 5Q-63 0-54-5Z" />
      <path id="rf-body" d="M-58.5 0v12q0 3 4.5 5l45 26q9 5 18 0l45-26q4.5-2 4.5-5V0Z" />
      <g id="rf-socket" stroke-width="1.2">
        <use href="#rf-lid" y="23" fill="var(--shadow)" filter="url(#rf-soft)" />
        <use href="#rf-body" fill="url(#rf-side)" stroke="var(--edge)" />
        <use href="#rf-lid" fill="url(#rf-top)" stroke="var(--stroke)" />
        <path d="M-44 17l8 4.6" stroke="#ff8942" stroke-width="2.4" stroke-linecap="round" />
      </g>
      <g id="rf-slice">
        <path d="M-29 0v12a29 14 0 0 0 58 0V0" fill="url(#rf-metal)" stroke="#8290a6" />
        <ellipse rx="29" ry="14" fill="#e1e9f4" stroke="#fff" />
      </g>
      <g id="rf-bar" stroke-linejoin="round" stroke="var(--bar-edge,#8796ac)" stroke-width="1">
        <path d="M-10 0 0 6 10 0 0-6Z" fill="var(--bar-top,#f1f6fb)" />
        <path d="M-10 0 0 6V36L-10 30Z" fill="var(--bar-left,#c4d0e0)" />
        <path d="M10 0 0 6V36L10 30Z" fill="var(--bar-right,#8393ad)" />
      </g>
      <g id="rf-trace" stroke-linecap="round" stroke-linejoin="round">
        <path d="M0 0 192 111M-16 9l75 43q5 3 5 9v8q0 6 6 9l63 37m-32-75 28 16q5 3 5 9v3q0 6 5 9l53 31"
          stroke="var(--wire)" stroke-width="1.6" />
        <path d="M0 0 192 111" stroke="#fa782b" stroke-width="2.5" />
        <circle cx="101" cy="58.4" r="10" fill="#ff7226" opacity=".6" filter="url(#rf-soft)" />
        <circle cx="101" cy="58.4" r="4" fill="#fff1d5" stroke="#ff8437" stroke-width="2.5" />
        <circle cx="133" cy="115" r="3" fill="var(--wire)" />
        <circle cx="101" cy="40" r="2.8" fill="var(--wire)" />
      </g>
    </defs>

    <path fill="url(#rf-grid)" mask="url(#rf-field)" d="M0 0h640v480H0z" />
    <g transform="translate(320 282)">
      <use href="#rf-trace" />
      <use href="#rf-trace" transform="scale(-1 1)" />
      <use href="#rf-trace" transform="scale(1 -1)" />
      <use href="#rf-trace" transform="scale(-1 -1)" />
      <path d="M-260 0h8m-4-4v8M252 0h8m-4-4v8M-4-185h8m-4-4v8M-4 148h8m-4-4v8"
        stroke="var(--stroke)" stroke-width="1.5" />
    </g>

    <!-- Storage and CLI -->
    <g transform="translate(128 155)">
      <use href="#rf-socket" />
      <use href="#rf-slice" y="-15" />
      <use href="#rf-slice" y="-31" />
      <use href="#rf-slice" y="-47" />
      <ellipse cy="-47" rx="21" ry="9" fill="#c4d0e1" stroke="#afbbcc" />
      <path d="M-19-30v1m0 15v1m0 15v1" stroke="#586780" stroke-linecap="round" stroke-width="3" />
    </g>
    <g transform="translate(512 155)">
      <use href="#rf-socket" />
      <path d="M-39-39q0-5 4-7L24-80q4-2 8 0l6 4-68 88-7-4q-2-1-2-5Z" fill="url(#rf-metal)" />
      <g transform="translate(4 -30) skewY(-30)">
        <rect x="-35" y="-26" width="70" height="52" rx="5" fill="#232f42" stroke="#a8b6cb" stroke-width="3" />
        <path d="m-19-9 10 9-10 9M0 9h13" stroke="#ff934e" stroke-width="4" stroke-linecap="round" stroke-linejoin="round" />
      </g>
    </g>

    <!-- Orchestrator with the rustflow mark on the top face -->
    <g transform="translate(320 247) scale(2)">
      <use href="#rf-socket" y="4" />
      <use href="#rf-lid" y="3" fill="#ff6811" opacity=".48" filter="url(#rf-soft)" />
      <use href="#rf-lid" stroke="#ff9a57" fill="#fc761b" />
      <use href="#rf-body" y="-15" fill="url(#rf-side)" stroke="var(--stroke)" />
      <use href="#rf-lid" y="-15" fill="url(#rf-top)" stroke="var(--stroke)" />
      <use href="#rf-body" y="-30" fill="url(#rf-amber)" stroke="#ed580d" />
      <use href="#rf-lid" y="-30" fill="url(#rf-hot)" stroke="#ffb775" />
      <g transform="translate(0 -30) scale(1 .58) rotate(45) scale(2.1) translate(-14 -14)">
        <path d="M8 9.5h7.2a3.3 3.3 0 0 1 0 6.6H11v3.4M14.6 16.1 19 20.5"
          stroke="white" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round" />
        <circle cx="20" cy="9.5" r="2.1" fill="white" />
      </g>
    </g>

    <!-- Worker and run metrics -->
    <g transform="translate(128 377)" stroke-linejoin="round">
      <use href="#rf-socket" />
      <path d="M-34-42 0-62 34-42 0-22Z" fill="#edf3fa" stroke="#fff" />
      <path d="M-34-42 0-22V17L-34-3Z" fill="#c1cedf" stroke="#b3c1d6" />
      <path d="M34-42 0-22V17L34-3Z" fill="#8b9db7" stroke="#8796ac" />
      <path d="M13-54-21-34v14l8 5v-14l34-20Z" fill="#ff8534" />
    </g>
    <g transform="translate(512 377)">
      <use href="#rf-socket" />
      <use href="#rf-bar" transform="translate(-23 -6) scale(1 .65)" />
      <use href="#rf-bar" y="-30" />
      <use href="#rf-bar" transform="translate(23 -58) scale(1 1.5)"
        style="--bar-top:#ffbb79; --bar-left:#ff8a39; --bar-right:#e2540b; --bar-edge:#f57523" />
    </g>
  </svg>
</template>

<style scoped>
.workflow {
  --grid: #d9e0ec;
  --wire: #b1bfd2;
  --stroke: #abbad1;
  --surface: #ffffff;
  --face: #e9eff7;
  --rim: #dbe4ef;
  --edge: #acbbcd;
  --shade: #a0b1c9;
  --shadow: #b5c4d9;
}

.dark .workflow {
  --grid: #263347;
  --wire: #455673;
  --stroke: #60738d;
  --surface: #33435a;
  --face: #1c2638;
  --rim: #2e3e55;
  --edge: #1e2b41;
  --shade: #10192a;
  --shadow: #000510;
}
</style>
