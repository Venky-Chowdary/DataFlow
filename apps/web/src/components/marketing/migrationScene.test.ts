import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { createMigrationScene } from "./migrationScene";

describe("migration WebGL scene", () => {
  it("reports unavailable WebGL so the caller can show the fallback", () => {
    const canvas = { getContext: () => null } as unknown as HTMLCanvasElement;
    assert.throws(() => createMigrationScene(canvas), /WebGL is unavailable/);
  });

  it("renders lines and points in perspective, resizes, and releases GPU resources", () => {
    const calls: [string, ...unknown[]][] = [];
    const gl = new Proxy<Record<string, unknown>>({}, {
      get(_target, key: string) {
        if (key === "getShaderParameter" || key === "getProgramParameter") return () => true;
        if (key === "getAttribLocation") return () => 1;
        if (key.startsWith("create") || key === "getUniformLocation") return () => ({ name: key });
        if (key === key.toUpperCase()) return key;
        return (...args: unknown[]) => calls.push([key, ...args]);
      },
    });
    const canvas = { getContext: () => gl, clientWidth: 400, clientHeight: 200, width: 0, height: 0 } as unknown as HTMLCanvasElement;
    const originalWindow = globalThis.window;
    Object.defineProperty(globalThis, "window", { value: { devicePixelRatio: 3 }, configurable: true });
    try {
      const scene = createMigrationScene(canvas);
      scene.render(2);
      assert.equal(canvas.width, 800);
      assert.equal(canvas.height, 400);
      assert.ok(calls.some(([name, value]) => name === "drawArrays" && value === "LINES"));
      assert.ok(calls.some(([name, value]) => name === "drawArrays" && value === "POINTS"));
      assert.ok(calls.some(([name, , value]) => name === "uniform1f" && value === 2));
      assert.ok(calls.some(([name, , source]) =>
        name === "shaderSource" && typeof source === "string"
        && source.includes("1.0 - smoothstep(0.1, 0.5, r)"),
      ));
      scene.dispose();
      assert.ok(calls.some(([name]) => name === "deleteBuffer"));
      assert.ok(calls.some(([name]) => name === "deleteProgram"));
    } finally {
      if (originalWindow === undefined) Reflect.deleteProperty(globalThis, "window");
      else Object.defineProperty(globalThis, "window", { value: originalWindow, configurable: true });
    }
  });
});
