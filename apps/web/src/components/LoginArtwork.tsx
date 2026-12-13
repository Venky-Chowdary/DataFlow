export function LoginArtwork() {
  return (
    <div className="lp-login-art" aria-hidden="true">
      <svg viewBox="0 0 560 250" focusable="false">
        <defs>
          <linearGradient id="login-art-platform" x1="0" x2="1" y1="0" y2="1">
            <stop stopColor="#d7fff1" stopOpacity=".24" />
            <stop offset="1" stopColor="#89d6be" stopOpacity=".04" />
          </linearGradient>
          <linearGradient id="login-art-core" x1="0" x2="1" y1="0" y2="1">
            <stop stopColor="#e0fff3" />
            <stop offset="1" stopColor="#76cdb2" />
          </linearGradient>
        </defs>
        <ellipse className="lp-login-art-orbit" cx="280" cy="145" rx="211" ry="76" />
        <ellipse className="lp-login-art-orbit lp-login-art-orbit--inner" cx="280" cy="145" rx="158" ry="55" />
        <path className="lp-login-art-shadow" d="M92 159 280 68l188 91-188 83Z" />
        <path className="lp-login-art-edge" d="M101 144 280 58l179 86v15l-179 82-179-82Z" />
        <path className="lp-login-art-plane" fill="url(#login-art-platform)" d="M101 144 280 58l179 86-179 82Z" />
        <path className="lp-login-art-grid" d="m160 116 180 81m-121-109 179 82M160 171 340 87M220 199l178-85" />
        <path className="lp-login-art-path" d="M115 144h76m178 0h76" />
        <circle className="lp-login-art-node" cx="115" cy="144" r="5" />
        <circle className="lp-login-art-node" cx="445" cy="144" r="5" />
        <g className="lp-login-art-core">
          <path className="lp-login-art-core-shadow" d="M280 38 335 57v43c0 44-24 68-55 85-31-17-55-41-55-85V57Z" />
          <path className="lp-login-art-shield" fill="url(#login-art-core)" d="M280 29 331 47v43c0 41-22 65-51 81-29-16-51-40-51-81V47Z" />
          <path className="lp-login-art-shield-inset" d="M280 43 317 56v34c0 31-16 51-37 64-21-13-37-33-37-64V56Z" />
          <rect className="lp-login-art-lock" x="265" y="82" width="30" height="25" rx="5" />
          <path className="lp-login-art-lock" d="M271 82v-8a9 9 0 0 1 18 0v8m-9 10v6" />
        </g>
        <circle className="lp-login-art-spark lp-login-art-spark--one" cx="160" cy="98" r="3" />
        <circle className="lp-login-art-spark lp-login-art-spark--two" cx="402" cy="112" r="3" />
      </svg>
    </div>
  );
}
