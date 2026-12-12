type Scene = { render: (time: number) => void; dispose: () => void };

const vertexShader = `
attribute vec3 a_position;
attribute vec4 a_color;
uniform float u_time;
uniform float u_aspect;
uniform float u_size;
varying vec4 v_color;
void main() {
  float yaw = 0.35 + sin(u_time * 0.13) * 0.20;
  float pitch = -0.50;
  vec3 p = a_position;
  p = vec3(p.x * cos(yaw) + p.z * sin(yaw), p.y,
           -p.x * sin(yaw) + p.z * cos(yaw));
  p = vec3(p.x, p.y * cos(pitch) - p.z * sin(pitch),
           p.y * sin(pitch) + p.z * cos(pitch));
  float depth = 5.8 - p.z;
  gl_Position = vec4(p.x * 2.25 / u_aspect, p.y * 2.25, 0.0, depth);
  gl_PointSize = u_size * (5.8 / depth);
  v_color = a_color;
}`;

const fragmentShader = `
precision mediump float;
varying vec4 v_color;
uniform float u_points;
void main() {
  float alpha = v_color.a;
  if (u_points > 0.5) {
    float r = length(gl_PointCoord - vec2(0.5));
    if (r > 0.5) discard;
    alpha *= 1.0 - smoothstep(0.1, 0.5, r);
  }
  gl_FragColor = vec4(v_color.rgb, alpha);
}`;

function shader(gl: WebGLRenderingContext, type: number, source: string): WebGLShader {
  const result = gl.createShader(type);
  if (!result) throw new Error("Unable to create WebGL shader");
  gl.shaderSource(result, source);
  gl.compileShader(result);
  if (!gl.getShaderParameter(result, gl.COMPILE_STATUS)) {
    const message = gl.getShaderInfoLog(result);
    gl.deleteShader(result);
    throw new Error(`WebGL shader compilation failed: ${message}`);
  }
  return result;
}

/** A small WebGL scene: real 3D geometry projected by the GPU, not a video. */
export function createMigrationScene(canvas: HTMLCanvasElement): Scene {
  const gl = canvas.getContext("webgl", { alpha: true, antialias: true });
  if (!gl) throw new Error("WebGL is unavailable");
  const vertex = shader(gl, gl.VERTEX_SHADER, vertexShader);
  let fragment: WebGLShader;
  try {
    fragment = shader(gl, gl.FRAGMENT_SHADER, fragmentShader);
  } catch (error) {
    gl.deleteShader(vertex);
    throw error;
  }
  const program = gl.createProgram();
  if (!program) {
    gl.deleteShader(vertex);
    gl.deleteShader(fragment);
    throw new Error("Unable to create WebGL program");
  }
  gl.attachShader(program, vertex);
  gl.attachShader(program, fragment);
  gl.linkProgram(program);
  gl.deleteShader(vertex);
  gl.deleteShader(fragment);
  if (!gl.getProgramParameter(program, gl.LINK_STATUS)) {
    const message = gl.getProgramInfoLog(program);
    gl.deleteProgram(program);
    throw new Error(`WebGL program link failed: ${message}`);
  }

  const data: number[] = [];
  const add = (x: number, y: number, z: number, r: number, g: number, b: number, a: number) =>
    data.push(x, y, z, r, g, b, a);
  // Three tilted orbital routes, joined by crossbars, around a central core.
  for (let ring = 0; ring < 3; ring++) {
    const radius = 1.15 + ring * 0.42;
    for (let i = 0; i < 96; i++) {
      for (const step of [i, i + 1]) {
        const angle = step * Math.PI * 2 / 96;
        add(Math.cos(angle) * radius, (ring - 1) * 0.24, Math.sin(angle) * radius, 0.24, 0.85, 0.74, 0.25 + ring * 0.06);
      }
    }
  }
  for (let i = 0; i < 16; i++) {
    const a = i * Math.PI * 2 / 16;
    for (const radius of [1.15, 1.99]) {
      add(Math.cos(a) * radius, radius === 1.15 ? -0.24 : 0.24, Math.sin(a) * radius, 0.36, 0.72, 0.68, 0.16);
    }
  }
  const lineCount = data.length / 7;
  for (let i = 0; i < 84; i++) {
    const a = i * 2.399963;
    const radius = 0.28 + (i % 7) * 0.105;
    add(Math.cos(a) * radius, ((i % 9) - 4) * 0.15, Math.sin(a) * radius, 0.49, 0.96, 0.81, 0.65);
  }
  for (let i = 0; i < 18; i++) {
    const a = i * Math.PI * 2 / 18;
    add(Math.cos(a) * 1.99, 0.24, Math.sin(a) * 1.99, 0.88, 0.77, 0.42, 0.95);
  }
  const buffer = gl.createBuffer();
  if (!buffer) {
    gl.deleteProgram(program);
    throw new Error("Unable to create WebGL buffer");
  }
  gl.bindBuffer(gl.ARRAY_BUFFER, buffer);
  gl.bufferData(gl.ARRAY_BUFFER, new Float32Array(data), gl.STATIC_DRAW);
  gl.useProgram(program);
  const position = gl.getAttribLocation(program, "a_position");
  const color = gl.getAttribLocation(program, "a_color");
  gl.enableVertexAttribArray(position);
  gl.vertexAttribPointer(position, 3, gl.FLOAT, false, 28, 0);
  gl.enableVertexAttribArray(color);
  gl.vertexAttribPointer(color, 4, gl.FLOAT, false, 28, 12);
  const time = gl.getUniformLocation(program, "u_time");
  const aspect = gl.getUniformLocation(program, "u_aspect");
  const size = gl.getUniformLocation(program, "u_size");
  const points = gl.getUniformLocation(program, "u_points");
  gl.enable(gl.BLEND);
  gl.blendFunc(gl.SRC_ALPHA, gl.ONE_MINUS_SRC_ALPHA);
  gl.clearColor(0, 0, 0, 0);

  return {
    render(seconds) {
      const ratio = Math.min(window.devicePixelRatio || 1, 2);
      const width = Math.max(1, Math.round(canvas.clientWidth * ratio));
      const height = Math.max(1, Math.round(canvas.clientHeight * ratio));
      if (canvas.width !== width || canvas.height !== height) {
        canvas.width = width;
        canvas.height = height;
      }
      gl.viewport(0, 0, width, height);
      gl.clear(gl.COLOR_BUFFER_BIT);
      gl.uniform1f(time, seconds);
      gl.uniform1f(aspect, width / height);
      gl.uniform1f(size, 5 * ratio);
      gl.uniform1f(points, 0);
      gl.drawArrays(gl.LINES, 0, lineCount);
      gl.uniform1f(points, 1);
      gl.drawArrays(gl.POINTS, lineCount, data.length / 7 - lineCount);
    },
    dispose() {
      gl.deleteBuffer(buffer);
      gl.deleteProgram(program);
    },
  };
}
