import { useEffect, useRef, useState } from "react";
import { createMigrationScene } from "./migrationScene";

/** Decorative visualization; the adjacent copy carries the information. */
export function MigrationJourney() {
  const canvasRef = useRef<HTMLCanvasElement>(null);
  const playingRef = useRef(false);
  const syncRef = useRef<() => void>(() => undefined);
  const [available, setAvailable] = useState(false);
  const [playing, setPlaying] = useState(false);
  const [reduced, setReduced] = useState(true);

  useEffect(() => {
    if (typeof window.matchMedia !== "function") {
      console.warn("Motion preference unavailable; keeping the visualization still.");
      return;
    }
    const media = window.matchMedia("(prefers-reduced-motion: reduce)");
    const update = () => {
      setReduced(media.matches);
      setPlaying(!media.matches);
    };
    update();
    media.addEventListener("change", update);
    return () => media.removeEventListener("change", update);
  }, []);

  useEffect(() => {
    const canvas = canvasRef.current;
    if (!canvas) return;
    if (typeof IntersectionObserver === "undefined" || typeof ResizeObserver === "undefined") {
      console.warn("Migration visualization unavailable; using static illustration.");
      return;
    }
    let scene: ReturnType<typeof createMigrationScene>;
    try {
      scene = createMigrationScene(canvas);
      scene.render(0);
      setAvailable(true);
    } catch (error) {
      console.warn("Migration visualization unavailable; using static illustration.", error);
      return;
    }
    let frame = 0;
    let visible = false;
    let contextLost = false;
    let elapsed = 0;
    let previous = 0;
    const tick = (now: number) => {
      if (previous) elapsed += Math.min(now - previous, 100);
      previous = now;
      scene.render(elapsed / 1000);
      frame = requestAnimationFrame(tick);
    };
    const sync = () => {
      cancelAnimationFrame(frame);
      previous = 0;
      if (contextLost) return;
      if (playingRef.current && visible && !document.hidden) frame = requestAnimationFrame(tick);
      else scene.render(elapsed / 1000);
    };
    syncRef.current = sync;
    const observer = new IntersectionObserver(([entry]) => {
      visible = entry.isIntersecting;
      sync();
    });
    observer.observe(canvas);
    document.addEventListener("visibilitychange", sync);
    const resize = new ResizeObserver(sync);
    resize.observe(canvas);
    const lost = () => {
      contextLost = true;
      cancelAnimationFrame(frame);
      setAvailable(false);
      console.warn("Migration visualization lost its WebGL context; using static illustration.");
    };
    canvas.addEventListener("webglcontextlost", lost);
    sync();
    return () => {
      cancelAnimationFrame(frame);
      observer.disconnect();
      resize.disconnect();
      document.removeEventListener("visibilitychange", sync);
      canvas.removeEventListener("webglcontextlost", lost);
      syncRef.current = () => undefined;
      scene.dispose();
    };
  }, []);

  useEffect(() => {
    playingRef.current = playing;
    syncRef.current();
  }, [playing]);

  return (
    <section className="mk-journey" aria-labelledby="mk-journey-title">
      <div className="mk-wrap">
        <div className="mk-journey-panel">
          <div className="mk-journey-copy">
            <p className="mk-journey-eyebrow"><span /> THE MIGRATION JOURNEY</p>
            <h2 id="mk-journey-title">From first connection to confidence.</h2>
            <p>Map the route, validate before writing, and see what the destination can prove. Review each step and the evidence available for your run.</p>
            <ol className="mk-journey-steps">
              <li><span>01</span> Connect</li>
              <li><span>02</span> Validate</li>
              <li><span>03</span> Verify</li>
            </ol>
          </div>
          <div className="mk-journey-visual">
            <div className="mk-journey-visual-label"><span>DATA FLOW</span><span>ILLUSTRATIVE</span></div>
            <svg className="mk-journey-fallback" viewBox="0 0 400 300" aria-hidden="true">
              <g fill="none" stroke="currentColor">
                <ellipse cx="200" cy="150" rx="150" ry="55" transform="rotate(-18 200 150)" />
                <ellipse cx="200" cy="150" rx="125" ry="75" transform="rotate(32 200 150)" />
                <ellipse cx="200" cy="150" rx="75" ry="125" transform="rotate(55 200 150)" />
                <circle cx="200" cy="150" r="44" />
              </g>
            </svg>
            <canvas ref={canvasRef} className={available ? "is-ready" : ""} aria-hidden="true" />
            <div className="mk-journey-core" aria-hidden="true"><span>DW</span></div>
            <div className="mk-journey-caption">A connected path, not a black box.</div>
            {available && !reduced ? (
              <button type="button" className="mk-journey-motion" onClick={() => setPlaying((value) => !value)}>
                {playing ? "Pause animation" : "Play animation"}
              </button>
            ) : null}
          </div>
        </div>
      </div>
    </section>
  );
}
