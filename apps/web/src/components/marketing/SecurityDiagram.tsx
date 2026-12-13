import { useId } from "react";

/** A conceptual security illustration; the detailed architecture is presented separately. */
export function SecurityDiagram() {
  const id = useId().replace(/[^a-zA-Z0-9-]/g, "");
  const plane = `security-plane-${id}`;
  const shield = `security-shield-${id}`;
  const glow = `security-glow-${id}`;

  return (
    <figure className="mk-security-visual" aria-labelledby={`${id}-caption`}>
      <div className="mk-security-visual-head">
        <div>
          <span className="mk-security-kicker">Security architecture</span>
          <h2>Protection at every boundary.</h2>
        </div>
        <span className="mk-security-example">Conceptual view</span>
      </div>
      <svg className="mk-security-art" viewBox="0 0 1000 500" aria-hidden="true" focusable="false">
        <defs>
          <linearGradient id={plane} x1="0" x2="1" y1="0" y2="1">
            <stop stopColor="#ffffff" />
            <stop offset="1" stopColor="#dce8e4" />
          </linearGradient>
          <linearGradient id={shield} x1="0" x2="1" y1="0" y2="1">
            <stop stopColor="#e9fff7" />
            <stop offset=".48" stopColor="#94d5c3" />
            <stop offset="1" stopColor="#267969" />
          </linearGradient>
          <radialGradient id={glow}>
            <stop stopColor="#8ad4c0" stopOpacity=".45" />
            <stop offset="1" stopColor="#8ad4c0" stopOpacity="0" />
          </radialGradient>
        </defs>
        <ellipse cx="500" cy="301" rx="440" ry="185" fill={`url(#${glow})`} />
        <path className="mk-security-shadow" d="M92 310 476 105 908 310 524 491Z" />
        <path className="mk-security-plane-side" d="M96 276 500 68 904 276 904 303 500 471 96 303Z" />
        <path className="mk-security-plane" fill={`url(#${plane})`} d="M96 276 500 68 904 276 500 445Z" />
        <path className="mk-security-grid" d="m197 224 405 177m-304-229 404 187M399 120l404 197M197 318l404-198M298 361l404-190M399 404l404-180" />
        <path className="mk-security-plane-inner" d="M215 277 500 132 785 277 500 398Z" />
        <path className="mk-security-orbit" d="M231 276 500 140 769 276 500 391Z" />
        <path className="mk-security-route" d="M153 276h150m394 0h150" />
        <circle className="mk-security-route-point" cx="153" cy="276" r="6" />
        <circle className="mk-security-route-point" cx="847" cy="276" r="6" />
        <path className="mk-security-pedestal-side" d="M341 285 500 205 659 285 659 316 500 391 341 316Z" />
        <path className="mk-security-pedestal" d="M341 285 500 205 659 285 500 360Z" />
        <path className="mk-security-shield-shadow" d="M500 132 587 163v68c0 65-42 105-87 128-45-23-87-63-87-128v-68Z" />
        <path className="mk-security-shield-edge" d="M500 112 590 143v70c0 66-43 110-90 134-47-24-90-68-90-134v-70Z" />
        <path className="mk-security-shield" fill={`url(#${shield})`} d="M500 105 584 134v71c0 64-39 104-84 128-45-24-84-64-84-128v-71Z" />
        <path className="mk-security-shield-inner" d="M500 127 562 149v56c0 49-28 81-62 101-34-20-62-52-62-101v-56Z" />
        <rect className="mk-security-lock" x="473" y="188" width="54" height="44" rx="9" />
        <path className="mk-security-lock" d="M483 188v-13a17 17 0 0 1 34 0v13" />
        <path className="mk-security-lock-key" d="M500 205v11" />
        <g className="mk-security-node"><circle cx="293" cy="202" r="19" /><path d="M285 202h16m-8-8v16" /></g>
        <g className="mk-security-node"><circle cx="707" cy="202" r="19" /><path d="m699 202 5 5 10-11" /></g>
        <g className="mk-security-node"><circle cx="295" cy="333" r="19" /><path d="M288 333h14m-7-7v14" /></g>
        <g className="mk-security-node"><circle cx="705" cy="333" r="19" /><path d="m697 333 5 5 10-11" /></g>
      </svg>
      <div className="mk-security-flow" aria-label="Transfer path: source to Datawrap engine to destination">
        <span>Source</span><span aria-hidden="true">→</span>
        <strong>Datawrap engine</strong><span aria-hidden="true">→</span>
        <span>Destination</span>
      </div>
      <figcaption id={`${id}-caption`} className="mk-security-caption">
        A conceptual view of the controls around a transfer. Some controls are configured by an administrator.
      </figcaption>
      <ul className="mk-security-boundaries">
        <li><span>01</span><strong>Identity</strong><small>Roles and optional SSO</small></li>
        <li><span>02</span><strong>Workspace</strong><small>Scoped access</small></li>
        <li><span>03</span><strong>Secrets</strong><small>Encrypted at rest</small></li>
        <li><span>04</span><strong>Audit</strong><small>Signed, linked entries</small></li>
      </ul>
    </figure>
  );
}
