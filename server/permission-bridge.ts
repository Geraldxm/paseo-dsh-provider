/**
 * Permission presets for DeepSeek Harness sessions, switched from Paseo.
 *
 * The harness's ACP bridge exposes only the model and reasoning effort: it returns no
 * ACP `modes` and registers no `session/set_mode`, so Paseo has no mode picker and a
 * session keeps the permission preset the profile launched with. The harness itself
 * can switch presets per session through its `permissionPresets` service; nothing on
 * the ACP wire reaches it.
 *
 * So the plugin mounts a small harness plugin of its own (this file's `BRIDGE_SOURCE`)
 * through a `--patch` overlay. It injects the harness's `agents` and
 * `permissionPresets` services and answers two requests, `state` and `set`, over an
 * extra pipe the connector opens as fd 3. The connector turns those into ACP `modes`
 * on `session/new` and `session/load`, and into `session/set_mode`.
 *
 * fd 3 rather than a socket file or a token in the environment: only the connector
 * holds the other end, and the bridge executes requests that arrive from it, so an
 * agent that somehow reached the pipe could not switch its own preset.
 */
import { createHash, randomBytes } from "node:crypto";
import { chmodSync, lstatSync, mkdirSync, readdirSync, renameSync, statSync, unlinkSync, writeFileSync } from "node:fs";
import { isAbsolute, join, relative, resolve, sep } from "node:path";
import type { Duplex } from "node:stream";
import { StringDecoder } from "node:string_decoder";

/** Environment flag that tells the bridge fd 3 is its channel. */
export const BRIDGE_FD_ENV = "PASEO_DSH_BRIDGE_FD";
export const BRIDGE_FD = 3;
const FILE_PREFIX = "permission-bridge-";
const STALE_FILE_MS = 10 * 60_000;

/**
 * The harness plugin. Plain ESM with no imports beyond Node built-ins, because it is
 * loaded from a cache file outside any package. It must never write to stdout, which
 * belongs to ACP.
 */
export const BRIDGE_SOURCE = String.raw`// Written by paseo-dsh-provider; do not edit. See server/permission-bridge.ts.
import { fstatSync } from "node:fs";
import net from "node:net";

export const name = "paseo-permission-bridge";
export const inject = ["agents", "permissionPresets", "sessions"];

export function apply(ctx) {
  if (process.env.${BRIDGE_FD_ENV} !== "${BRIDGE_FD}") return;
  delete process.env.${BRIDGE_FD_ENV};
  try {
    if (!fstatSync(${BRIDGE_FD}).isSocket()) return;
  } catch {
    return;
  }
  // Without session persistence a switch cannot be confirmed on disk: no bridge.
  if (typeof ctx.sessions?.flush !== "function") return;
  const presets = ctx.permissionPresets;
  const socket = new net.Socket({ fd: ${BRIDGE_FD}, readable: true, writable: true });
  socket.setEncoding("utf8");
  socket.on("error", () => undefined);
  const send = (frame) => {
    if (!socket.destroyed) socket.write(JSON.stringify(frame) + "\n");
  };
  const catalog = () => presets.names.map((preset) => {
    const option = presets.optionOf(preset);
    const spec = presets.resolve(preset);
    return {
      id: option.value,
      name: option.name,
      ...(option.description === undefined ? {} : { description: option.description }),
      sandbox: spec.sandbox,
      approval: spec.approval,
    };
  });
  // "rejected": refused before anything changed. "unknown": failed after a switch was
  // attempted, so the session's preset is not known from this answer.
  const refuse = (message) => Object.assign(new Error(message), { stage: "rejected" });
  const sessionOf = (sessionId) => {
    const agent = typeof sessionId === "string" ? ctx.agents.get(sessionId) : undefined;
    if (agent === undefined) throw refuse("no live DeepSeek Harness session " + String(sessionId));
    return agent.session;
  };
  // Wait until the preset is on disk, so a resume after a crash sees what was answered.
  const flush = (session) => ctx.sessions.flush(session);
  const withCatalog = (current) => {
    try {
      return { current, presets: catalog() };
    } catch {
      return { current, presets: [] };
    }
  };
  const handle = async (request) => {
    if (request.method === "state") {
      const session = sessionOf(request.sessionId);
      await flush(session);
      return withCatalog(presets.current(session));
    }
    if (request.method !== "set") throw refuse("unknown bridge method " + String(request.method));
    const session = sessionOf(request.sessionId);
    const preset = request.preset;
    // Selecting the state the session is already in succeeds, custom included.
    if (preset === presets.current(session)) {
      await flush(session);
      return withCatalog(presets.current(session));
    }
    if (typeof preset !== "string" || !presets.names.includes(preset)) {
      throw refuse("unknown permission preset " + String(preset) + " (available: " + presets.names.join(", ") + ")");
    }
    const previous = presets.current(session);
    try {
      presets.set(session, preset);
      await flush(session);
      return withCatalog(presets.current(session));
    } catch (error) {
      // Put a named previous preset back, so a half-applied switch does not outlive
      // the failure (on disk included). A custom previous state cannot be rebuilt.
      if (presets.names.includes(previous)) {
        try {
          presets.set(session, previous);
          await flush(session);
        } catch {
          // The connector reads the state back and stops the harness if unsure.
        }
      }
      throw Object.assign(error instanceof Error ? error : new Error(String(error)), { stage: "unknown" });
    }
  };
  let buffer = "";
  socket.on("data", (chunk) => {
    buffer += chunk;
    let newline;
    while ((newline = buffer.indexOf("\n")) >= 0) {
      const line = buffer.slice(0, newline).trim();
      buffer = buffer.slice(newline + 1);
      if (line === "") continue;
      let request;
      try {
        request = JSON.parse(line);
      } catch {
        continue;
      }
      if (request === null || typeof request !== "object" || typeof request.id !== "string") continue;
      handle(request).then(
        (result) => send({ id: request.id, result }),
        (error) =>
          send({
            id: request.id,
            error: {
              message: error instanceof Error ? error.message : String(error),
              stage: error?.stage === "rejected" ? "rejected" : "unknown",
            },
          }),
      );
    }
  });
  send({ type: "ready" });
  ctx.effect(() => () => socket.destroy(), "paseo-permission-bridge");
}
`;

export interface BridgeOverlay {
  path: string;
  hash: string;
}

/**
 * Write the bridge module and its overlay under `$DSH_HOME/cache/paseo-dsh-provider`.
 * Content-addressed and rewritten on every launch, like the providers overlay, so a
 * file someone else placed there is never trusted. Never throws.
 */
export function bridgeOverlay(home: string, cacheDirectory: string): BridgeOverlay | undefined {
  try {
    const hash = createHash("sha256").update(BRIDGE_SOURCE).digest("hex").slice(0, 16);
    if (!privateDirectory(home, cacheDirectory)) return undefined;
    const modulePath = join(cacheDirectory, `${FILE_PREFIX}${hash}.mjs`);
    const overlayPath = join(cacheDirectory, `${FILE_PREFIX}${hash}.yml`);
    writeAtomically(modulePath, BRIDGE_SOURCE);
    writeAtomically(
      overlayPath,
      [
        "# Written by paseo-dsh-provider; do not edit.",
        "- insert:",
        "    - id: paseo-permission-bridge",
        `      name: ${JSON.stringify(modulePath)}`,
        "",
      ].join("\n"),
    );
    removeStale(cacheDirectory, hash);
    return { path: overlayPath, hash };
  } catch {
    return undefined;
  }
}

/**
 * The harness runs the bridge module as trusted code, so every directory from
 * `$DSH_HOME` down to the cache must be a real directory (no symlink that could point
 * into a workspace), owned by this user and closed to group and others. Directories
 * this plugin creates below `$DSH_HOME` are tightened when loose; anything else that
 * fails the check means no bridge.
 */
function privateDirectory(home: string, directory: string): boolean {
  mkdirSync(directory, { recursive: true, mode: 0o700 });
  const uid = typeof process.getuid === "function" ? process.getuid() : undefined;
  const root = resolve(home);
  const target = resolve(directory);
  const rel = relative(root, target);
  if (rel.startsWith("..") || isAbsolute(rel)) return false;
  const chain = [root];
  for (const part of rel.split(sep).filter(Boolean)) chain.push(join(chain[chain.length - 1], part));
  for (const [index, path] of chain.entries()) {
    const stats = lstatSync(path);
    if (!stats.isDirectory() || stats.isSymbolicLink()) return false;
    if (uid !== undefined && stats.uid !== uid) return false;
    if ((stats.mode & 0o022) !== 0) {
      // Only the plugin's own cache levels are tightened; `$DSH_HOME` and `cache` belong to the harness.
      if (index < chain.length - 1) return false;
      chmodSync(path, 0o700);
      if ((lstatSync(path).mode & 0o077) !== 0) return false;
    }
  }
  if ((lstatSync(target).mode & 0o077) !== 0) chmodSync(target, 0o700);
  return (lstatSync(target).mode & 0o077) === 0;
}

function writeAtomically(path: string, content: string): void {
  const staging = `${path}.${process.pid}.${randomBytes(8).toString("hex")}.tmp`;
  // `wx`: never write through a file or link someone else put at the staging name.
  writeFileSync(staging, content, { mode: 0o600, flag: "wx" });
  renameSync(staging, path);
}

function removeStale(directory: string, keepHash: string): void {
  const cutoff = Date.now() - STALE_FILE_MS;
  for (const name of readdirSync(directory)) {
    if (!name.startsWith(FILE_PREFIX) || name.includes(keepHash)) continue;
    try {
      const file = join(directory, name);
      if (statSync(file).mtimeMs < cutoff) unlinkSync(file);
    } catch {
      // Another connection may have removed it first.
    }
  }
}

export interface BridgePreset {
  id: string;
  name: string;
  description?: string;
  sandbox?: string;
  approval?: string;
}

/**
 * The bridge answered with an error. `rejected` means it refused before changing
 * anything; `unknown` means a switch was attempted and its outcome is not known.
 */
export class BridgeAnswerError extends Error {
  constructor(
    message: string,
    readonly stage: "rejected" | "unknown",
  ) {
    super(message);
  }
}

export interface BridgeState {
  current: string;
  presets: BridgePreset[];
}

/** The connector's end of fd 3. */
export class BridgeClient {
  private readonly pending = new Map<string, { resolve: (state: BridgeState) => void; reject: (error: Error) => void; timer: NodeJS.Timeout }>();
  private readonly decoder = new StringDecoder("utf8");
  private buffer = "";
  private closed = false;
  private markReady: () => void = () => undefined;
  /** Settles when the bridge announced itself; never rejects. */
  readonly ready: Promise<boolean>;
  private settleReady: (value: boolean) => void = () => undefined;

  constructor(private readonly stream: Duplex) {
    this.ready = new Promise<boolean>((resolve) => {
      this.settleReady = resolve;
    });
    this.markReady = () => this.settleReady(true);
    stream.on("data", (chunk: Buffer | string) => this.onText(typeof chunk === "string" ? chunk : this.decoder.write(chunk)));
    stream.on("error", () => this.close());
    stream.on("close", () => this.close());
    stream.on("end", () => this.close());
  }

  /** Wait for the bridge, then send one request; rejects on timeout or a bridge error. */
  async request(method: "state" | "set", params: Record<string, unknown>, timeoutMs: number): Promise<BridgeState> {
    const deadline = Date.now() + timeoutMs;
    const ready = await Promise.race([this.ready, delay(timeoutMs).then(() => false)]);
    if (!ready || this.closed) throw new Error("the permission bridge is not available");
    return new Promise<BridgeState>((resolve, reject) => {
      const id = randomBytes(12).toString("hex");
      const timer = setTimeout(() => {
        this.pending.delete(id);
        reject(new Error(`the permission bridge did not answer ${method} in time`));
      }, Math.max(1, deadline - Date.now()));
      timer.unref?.();
      this.pending.set(id, { resolve, reject, timer });
      this.stream.write(`${JSON.stringify({ id, method, ...params })}\n`);
    });
  }

  close(): void {
    if (this.closed) return;
    this.closed = true;
    this.settleReady(false);
    for (const entry of this.pending.values()) {
      clearTimeout(entry.timer);
      entry.reject(new Error("the permission bridge closed"));
    }
    this.pending.clear();
    try {
      this.stream.destroy();
    } catch {
      // Already gone.
    }
  }

  private onText(chunk: string): void {
    this.buffer += chunk;
    let newline;
    while ((newline = this.buffer.indexOf("\n")) >= 0) {
      const line = this.buffer.slice(0, newline).trim();
      this.buffer = this.buffer.slice(newline + 1);
      if (line === "") continue;
      let frame: { id?: unknown; type?: unknown; result?: BridgeState; error?: { message?: string; stage?: unknown } };
      try {
        frame = JSON.parse(line);
      } catch {
        continue;
      }
      if (frame?.type === "ready") {
        this.markReady();
        continue;
      }
      if (typeof frame?.id !== "string") continue;
      const entry = this.pending.get(frame.id);
      if (!entry) continue;
      this.pending.delete(frame.id);
      clearTimeout(entry.timer);
      if (frame.error) {
        entry.reject(
          new BridgeAnswerError(frame.error.message ?? "permission bridge error", frame.error.stage === "rejected" ? "rejected" : "unknown"),
        );
      }
      else if (isState(frame.result)) entry.resolve(frame.result);
      else entry.reject(new Error("malformed permission bridge answer"));
    }
  }
}

function isState(value: unknown): value is BridgeState {
  const state = value as BridgeState | undefined;
  return typeof state?.current === "string" && Array.isArray(state.presets);
}

function delay(ms: number): Promise<void> {
  return new Promise((resolve) => {
    const timer = setTimeout(resolve, ms);
    timer.unref?.();
  });
}

export interface AcpMode {
  id: string;
  name: string;
  description?: string;
}

/**
 * Labels for the sandbox/approval pairs the harness ships. Keyed by the pair rather than
 * the preset name, because a profile can rebind a name to other settings.
 */
const KNOWN_PAIRS: Record<string, { name: string; description: string }> = {
  "read-only/ask": { name: "Read only", description: "Read-only sandbox; anything else asks for approval." },
  "workspace-write/ask": { name: "Workspace write", description: "Writes inside the workspace; anything else asks for approval." },
  "danger-full-access/never": { name: "Full access", description: "No sandbox and no approval prompts." },
};

function toAcpMode(preset: BridgePreset): AcpMode {
  const known = KNOWN_PAIRS[`${preset.sandbox}/${preset.approval}`];
  // A label the profile set itself wins; the harness falls back to the key otherwise.
  const name = preset.name !== preset.id ? preset.name : known?.name ?? preset.name;
  const description =
    preset.description ?? known?.description ?? (preset.sandbox && preset.approval ? `Sandbox ${preset.sandbox}, approval ${preset.approval}.` : undefined);
  return { id: preset.id, name, ...(description === undefined ? {} : { description }) };
}

/**
 * ACP `modes` for a session, from the bridge's answer. A session whose settings match
 * no preset reports the harness's `custom`; it is listed so the picker shows the truth,
 * and selecting it only succeeds while the session is still in that state.
 */
export function toAcpModes(state: BridgeState): { currentModeId: string; availableModes: AcpMode[] } | undefined {
  // Without the preset list there is nothing to pick from, and the current id could
  // not be told apart from a real custom state.
  if (state.presets.length === 0) return undefined;
  const availableModes = state.presets.map(toAcpMode);
  if (!availableModes.some((mode) => mode.id === state.current)) {
    availableModes.push({ id: state.current, name: "Custom", description: "Sandbox and approval settings that match no preset." });
  }
  return { currentModeId: state.current, availableModes };
}
