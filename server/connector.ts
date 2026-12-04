/**
 * ACP connector for DeepSeek Harness.
 *
 * The harness speaks ACP v1 over stdio, but three things Paseo needs are missing or
 * misnamed on that wire:
 *
 * 1. `session/list` reports only `{ sessionId, cwd }`, so the import list would show
 *    untitled rows with an epoch date. The harness does persist a title and a
 *    last-prompt time, so this connector fills both in.
 * 2. Every catalog probe leaves a persisted session behind that carries no title and
 *    no activity, and one ACP page holds a hundred of them. The connector pages
 *    through the harness list itself and returns only sessions with metadata.
 * 3. The harness resumes persisted sessions but never advertises `loadSession`, and
 *    Paseo treats a provider as importable only when that flag is set. The connector
 *    advertises it and answers `session/load` with `session/resume`, which has the
 *    same response shape and likewise does not replay history.
 *
 * Running in-process (rather than as a child command) keeps the plugin free of any
 * machine-specific path, which is what makes it distributable.
 */
import { spawnProcess, terminateProcess } from "@getpaseo/plugin/server";
import type { ChildProcessWithoutNullStreams } from "node:child_process";
import type { Duplex } from "node:stream";
import type { AcpConnector, AcpStream, AcpStreamMessage } from "@getpaseo/plugin/server/acp";
import { execFileSync } from "node:child_process";
import { StringDecoder } from "node:string_decoder";
import { dshLaunch } from "./desktop-providers";
import { readSessionHistory } from "./history";
import { BRIDGE_FD, BridgeAnswerError, BridgeClient, toAcpModes, type BridgeState } from "./permission-bridge";
import { SessionMetadata } from "./session-metadata";

const INNER_ID_PREFIX = "dsh-connector-";
/** Paseo times a plugin provider request out at 30 s. */
const LIST_TOTAL_BUDGET_MS = 20_000;
const LIST_PAGE_TIMEOUT_MS = 8_000;
const LIST_MAX_PAGES = 10;
const LIST_MAX_ENTRIES = 200;
/** How long the harness gets to exit on its own after its stdin ends. */
const EXIT_GRACE_MS = 5_000;
/** How long a session open waits for the bridge before it goes out without modes. */
const MODES_STATE_TIMEOUT_MS = 1_500;
const MODE_SET_TIMEOUT_MS = 5_000;
const MODE_VERIFY_TIMEOUT_MS = 2_000;

interface SessionEntry {
  sessionId: string;
  cwd: string;
  title?: string;
  updatedAt?: string;
  [key: string]: unknown;
}

export function createDshConnector(metadata = new SessionMetadata()): AcpConnector {
  return () => openStream(metadata);
}

function openStream(metadata: SessionMetadata): AcpStream {
  const launch = dshLaunch();
  // With the bridge, fd 3 is an extra pipe that only the bridge inside the harness reads.
  const child = spawnProcess(launch.command[0], launch.command.slice(1), {
    env: launch.env,
    stdio: launch.bridge ? ["pipe", "pipe", "pipe", "pipe"] : "pipe",
  }) as ChildProcessWithoutNullStreams;
  const bridge = launch.bridge ? new BridgeClient(child.stdio[BRIDGE_FD] as unknown as Duplex) : undefined;

  const pendingInner = new Map<string, { resolve: (value: Record<string, unknown>) => void; reject: (error: Error) => void; timer: NodeJS.Timeout }>();
  let sequence = 0;
  let closed = false;
  let emit: (message: AcpStreamMessage) => void = () => undefined;
  let closeReadable: () => void = () => undefined;
  const queued: AcpStreamMessage[] = [];

  const deliver = (message: AcpStreamMessage) => {
    if (closed) return;
    if (queued.length > 0 || emit === undefined) queued.push(message);
    else emit(message);
  };

  const fail = (error: Error) => {
    for (const entry of pendingInner.values()) {
      clearTimeout(entry.timer);
      entry.reject(error);
    }
    pendingInner.clear();
  };

  /**
   * Stop the harness. "graceful" ends its stdin, which makes the ACP app exit through
   * its own teardown (sessions flushed, tool process groups stopped), and kills it only
   * if it is still alive after the grace period; "kill" stops it at once.
   */
  const shutdown = (mode: "graceful" | "kill" = "graceful") => {
    if (closed) return;
    closed = true;
    fail(new Error("ACP connector closed"));
    bridge?.close();
    try {
      child.stdin?.end();
    } catch {
      // The harness may already have exited.
    }
    const kill = () => {
      if (child.exitCode !== null || child.signalCode !== null) return;
      // Tool commands run in their own process groups, which a kill of the harness
      // alone would leave running; stop those first.
      killDescendantGroups(child.pid);
      void terminateProcess(child, "SIGKILL").catch(() => undefined);
    };
    if (mode === "kill") {
      kill();
      return;
    }
    const forced = setTimeout(kill, EXIT_GRACE_MS);
    forced.unref?.();
  };

  // --- harness to Paseo -------------------------------------------------------

  const clientDecoder = new StringDecoder("utf8");
  let clientBuffer = "";

  /**
   * Everything bound for Paseo leaves in arrival order through one chain, so a session
   * response that waits for the bridge never lets a later frame overtake it.
   */
  let outbound: Promise<void> = Promise.resolve();
  const enqueue = (task: () => void | Promise<void>) => {
    outbound = outbound.then(task).catch(() => undefined);
  };
  const forward = (frame: AcpStreamMessage) => enqueue(() => deliver(frame));

  const onHarnessFrame = (frame: AcpStreamMessage & { id?: string | number | null }) => {
    const id = frame.id;
    const keyed = typeof id === "string" || typeof id === "number";
    const failed = "error" in frame && Boolean((frame as { error?: unknown }).error);
    const load = keyed ? pendingLoads.get(id) : undefined;
    if (load !== undefined) {
      pendingLoads.delete(id as string | number);
      if (failed) {
        explainResumeError(frame);
        forward(frame as AcpStreamMessage);
        return;
      }
      if ("result" in frame) advertiseLoadSession(frame);
      enqueue(async () => {
        replayHistory(load.nativeId);
        await addModes(frame as AcpStreamMessage, load.nativeId);
        deliver(frame as AcpStreamMessage);
      });
      return;
    }
    if (keyed && pendingNews.delete(id) && !failed) {
      const sessionId = (frame as { result?: { sessionId?: unknown } }).result?.sessionId;
      if ("result" in frame) advertiseLoadSession(frame);
      enqueue(async () => {
        if (typeof sessionId === "string") await addModes(frame as AcpStreamMessage, sessionId);
        deliver(frame as AcpStreamMessage);
      });
      return;
    }
    if (typeof id === "string" && pendingInner.has(id)) {
      const entry = pendingInner.get(id)!;
      pendingInner.delete(id);
      clearTimeout(entry.timer);
      if ("error" in frame && frame.error) entry.reject(new Error(frame.error.message));
      else entry.resolve((frame as { result?: Record<string, unknown> }).result ?? {});
      return;
    }
    if (typeof id === "string" && id.startsWith(INNER_ID_PREFIX)) {
      // A late answer to a timed-out inner request must never reach the client.
      return;
    }
    if ("result" in frame) advertiseLoadSession(frame);
    forward(frame as AcpStreamMessage);
  };

  const onHarnessText = (chunk: string) => {
    clientBuffer += chunk;
    let newline;
    while ((newline = clientBuffer.indexOf("\n")) >= 0) {
      const line = clientBuffer.slice(0, newline).trim();
      clientBuffer = clientBuffer.slice(newline + 1);
      if (line === "") continue;
      try {
        onHarnessFrame(JSON.parse(line));
      } catch {
        // Not a protocol frame; drop it rather than corrupting the client's parser.
      }
    }
  };

  child.stdout.on("data", (chunk: Buffer) => onHarnessText(clientDecoder.write(chunk)));
  child.stdout.on("end", () => onHarnessText(clientDecoder.end()));
  // The harness writes diagnostics to stderr; Paseo does not surface them.
  child.stderr.on("data", () => undefined);
  child.stdout.on("error", () => shutdown());
  child.stdin.on("error", () => shutdown());
  child.on("error", () => shutdown());
  child.on("exit", () => {
    closed = true;
    fail(new Error("DeepSeek Harness exited"));
    try {
      closeReadable();
    } catch {
      // Already closed by the consumer.
    }
  });

  // --- Paseo to harness -------------------------------------------------------

  const writeRaw = (frame: unknown) => {
    if (closed) return;
    child.stdin.write(`${JSON.stringify(frame)}\n`);
  };

  const innerRequest = (method: string, params: Record<string, unknown>) =>
    new Promise<Record<string, unknown>>((resolve, reject) => {
      const id = `${INNER_ID_PREFIX}${++sequence}`;
      const timer = setTimeout(() => {
        pendingInner.delete(id);
        reject(new Error(`DeepSeek Harness did not answer ${method} in time`));
      }, LIST_PAGE_TIMEOUT_MS);
      timer.unref?.();
      pendingInner.set(id, { resolve, reject, timer });
      writeRaw({ jsonrpc: "2.0", id, method, params });
    });

  const answer = (id: string | number, message: Record<string, unknown>) => {
    forward({ jsonrpc: "2.0", id, ...message } as AcpStreamMessage);
  };

  // --- permission presets as ACP modes ----------------------------------------

  /** Attach the session's permission presets as ACP `modes`; best effort. */
  const addModes = async (frame: AcpStreamMessage, sessionId: string) => {
    if (bridge === undefined) return;
    const result = (frame as { result?: Record<string, unknown> }).result;
    if (!result || typeof result !== "object") return;
    try {
      const state = await bridge.request("state", { sessionId }, MODES_STATE_TIMEOUT_MS);
      const modes = toAcpModes(state);
      if (modes !== undefined) result.modes = modes;
    } catch {
      // Without the bridge the session opens as before, with no mode picker.
    }
  };

  const announceMode = (sessionId: string, state: BridgeState) => {
    forward({
      jsonrpc: "2.0",
      method: "session/update",
      params: { sessionId, update: { sessionUpdate: "current_mode_update", currentModeId: state.current } },
    } as AcpStreamMessage);
  };

  /**
   * `session/set_mode`, answered here because the harness does not implement it.
   *
   * A preset switch applies synchronously inside the harness, so a lost answer does not
   * mean nothing changed. Any failure is checked against the session's real preset:
   * when it is the requested one the switch succeeded; when it is another, Paseo is told
   * which (so its own rollback targets the truth); when it cannot be read, the harness
   * is shut down rather than left running under a preset Paseo does not show.
   */
  const runSetMode = async (id: string | number, params: Record<string, unknown>) => {
    const sessionId = params.sessionId;
    const modeId = params.modeId;
    if (bridge === undefined) {
      answer(id, {
        error: {
          code: -32601,
          message:
            "DeepSeek Harness permission modes are unavailable: the permission bridge is off (agents.providers.dsh.permissionModes) or the command has no --profile",
        },
      });
      return;
    }
    if (typeof sessionId !== "string" || typeof modeId !== "string") {
      answer(id, { error: { code: -32602, message: "session/set_mode needs a sessionId and a modeId" } });
      return;
    }
    let failure: unknown;
    try {
      const state = await bridge.request("set", { sessionId, preset: modeId }, MODE_SET_TIMEOUT_MS);
      answer(id, { result: {} });
      announceMode(sessionId, state);
      return;
    } catch (error) {
      failure = error;
    }
    const reason = failure instanceof Error ? failure.message : String(failure);
    if (failure instanceof BridgeAnswerError && failure.stage === "rejected") {
      // Refused before anything changed (unknown preset or session).
      answer(id, { error: { code: -32603, message: `Could not switch the permission mode to ${modeId}: ${reason}` } });
      return;
    }
    let state: BridgeState | undefined;
    try {
      state = await bridge.request("state", { sessionId }, MODE_VERIFY_TIMEOUT_MS);
    } catch {
      state = undefined;
    }
    // After a failed switch, "custom" names no particular sandbox/approval pair, so it
    // cannot show whether the attempt changed anything: treat it as unreadable.
    if (state !== undefined && state.current === "custom" && modeId !== "custom") state = undefined;
    if (state === undefined) {
      // A switch may have happened and the preset cannot be read back. Cancel the
      // session's turn, then stop the harness through its own teardown.
      enqueue(() => {
        deliver({
          jsonrpc: "2.0",
          id,
          error: {
            code: -32603,
            message: `Could not switch the permission mode (${reason}) or read it back; the DeepSeek Harness process is being stopped so it cannot run under an unknown preset`,
          },
        } as AcpStreamMessage);
        writeRaw({ jsonrpc: "2.0", method: "session/cancel", params: { sessionId } });
        shutdown("graceful");
      });
      return;
    }
    // Report the real preset before the answer: Paseo decides its rollback from the
    // mode it holds when the answer arrives.
    announceMode(sessionId, state);
    if (state.current === modeId) {
      answer(id, { result: {} });
      return;
    }
    answer(id, { error: { code: -32603, message: `Could not switch the permission mode to ${modeId}: ${reason}` } });
  };

  const runList = async (id: string | number, params: Record<string, unknown>) => {
    const requested = typeof params.limit === "number" && params.limit > 0 ? params.limit : LIST_MAX_ENTRIES;
    const wanted = Math.min(requested, LIST_MAX_ENTRIES);
    const cwd = typeof params.cwd === "string" ? params.cwd : undefined;
    const deadline = Date.now() + LIST_TOTAL_BUDGET_MS;
    const sessions: SessionEntry[] = [];
    let cursor = typeof params.cursor === "string" ? params.cursor : undefined;
    let exhausted = false;

    for (let page = 0; page < LIST_MAX_PAGES; page++) {
      if (Date.now() > deadline) break;
      let result: Record<string, unknown>;
      try {
        result = await innerRequest("session/list", {
          ...(cwd === undefined ? {} : { cwd }),
          ...(cursor === undefined ? {} : { cursor }),
        });
      } catch (error) {
        if (sessions.length > 0) break;
        answer(id, { error: { code: -32603, message: error instanceof Error ? error.message : String(error) } });
        return;
      }
      const pageSessions = Array.isArray(result.sessions) ? (result.sessions as SessionEntry[]) : [];
      for (const raw of pageSessions) {
        const entry = enrich(metadata, raw);
        if (entry.title === undefined && entry.updatedAt === undefined) continue;
        sessions.push(entry);
        if (sessions.length >= wanted) break;
      }
      cursor = typeof result.nextCursor === "string" ? result.nextCursor : undefined;
      if (sessions.length >= wanted || cursor === undefined) {
        exhausted = cursor === undefined;
        break;
      }
    }

    answer(id, {
      result: {
        sessions: sessions.slice(0, wanted),
        ...(exhausted || cursor === undefined ? {} : { nextCursor: cursor }),
      },
    });
  };

  const onClientFrame = (frame: AcpStreamMessage) => {
    const request = frame as { method?: string; id?: string | number | null; params?: Record<string, unknown> };
    if (typeof request.method === "string" && request.id !== undefined && request.id !== null) {
      if (request.method === "session/load") {
        const nativeId = request.params?.sessionId;
        if (typeof nativeId === "string") pendingLoads.set(request.id, { nativeId });
        writeRaw({ ...frame, method: "session/resume" });
        return;
      }
      if (request.method === "session/list") {
        void runList(request.id, request.params ?? {});
        return;
      }
      if (request.method === "session/set_mode") {
        void runSetMode(request.id, request.params ?? {});
        return;
      }
      if (request.method === "session/new") pendingNews.add(request.id);
    }
    writeRaw(frame);
  };

  /** `session/load` requests in flight, by client id, with the session they load. */
  const pendingLoads = new Map<string | number, { nativeId: string }>();
  /** `session/new` requests in flight, by client id. */
  const pendingNews = new Set<string | number>();

  /**
   * Replay the persisted conversation before the load response, which is when an ACP
   * agent normally sends history. A session with no readable log still opens. Runs
   * inside the outbound chain, so it delivers directly.
   */
  const replayHistory = (nativeId: string) => {
    try {
      const updates = readSessionHistory(nativeId);
      for (const update of updates) {
        deliver({ jsonrpc: "2.0", method: "session/update", params: { sessionId: nativeId, update } } as AcpStreamMessage);
      }
    } catch {
      // History is best effort; a broken log must not fail the import.
    }
  };

  const readable = new ReadableStream<AcpStreamMessage>({
    start(streamController) {
      closeReadable = () => streamController.close();
      emit = (message) => streamController.enqueue(message);
      for (const message of queued.splice(0)) streamController.enqueue(message);
    },
    cancel() {
      shutdown();
    },
  });

  const writable = new WritableStream<AcpStreamMessage>({
    write(message) {
      onClientFrame(message);
    },
    close() {
      shutdown("graceful");
    },
    abort() {
      shutdown("kill");
    },
  });

  liveChildren.add(child);
  child.on("exit", () => liveChildren.delete(child));

  return { readable, writable };
}

/** Fill in the two ACP fields the harness leaves out of a list entry. */
function enrich(metadata: SessionMetadata, raw: SessionEntry): SessionEntry {
  if (typeof raw?.sessionId !== "string" || typeof raw?.cwd !== "string") return raw;
  const facts = metadata.factsFor(raw.sessionId);
  if (!facts) return raw;
  const entry: SessionEntry = { ...raw };
  if (entry.title === undefined && facts.title !== undefined) entry.title = facts.title;
  if (entry.updatedAt === undefined && facts.lastPromptAt !== undefined) {
    entry.updatedAt = new Date(facts.lastPromptAt).toISOString();
  }
  return entry;
}

/**
 * The harness refuses a resume while the desktop app still writes that session, and
 * Paseo only shows the generic message. Fold the harness detail into the message so
 * the import failure says what to do about it.
 */
function explainResumeError(frame: AcpStreamMessage): void {
  const error = (frame as { error?: { message?: string; data?: { details?: unknown } } }).error;
  if (!error || typeof error.message !== "string") return;
  const details = error.data?.details;
  if (typeof details !== "string" || details === "") return;
  if (error.message.includes(details)) return;
  error.message = `${error.message}: ${details}`;
}

/** Paseo gates importability on `loadSession`, which the harness omits. */
function advertiseLoadSession(frame: AcpStreamMessage): void {
  const result = (frame as { result?: { agentCapabilities?: Record<string, unknown> } }).result;
  const capabilities = result?.agentCapabilities;
  if (!capabilities || capabilities.loadSession === true) return;
  result!.agentCapabilities = { ...capabilities, loadSession: true };
}

/**
 * SIGKILL every process group below `root` (POSIX only). The harness starts tool
 * commands detached, so they are not in its own group and would outlive it.
 */
export function killDescendantGroups(root: number | undefined): void {
  if (root === undefined || process.platform === "win32") return;
  let table: string;
  try {
    table = execFileSync("ps", ["-A", "-o", "pid=,ppid=,pgid="], { encoding: "utf8", timeout: 2_000 });
  } catch {
    return;
  }
  const children = new Map<number, Array<{ pid: number; pgid: number }>>();
  let ownGroup: number | undefined;
  for (const line of table.split("\n")) {
    const [pid, ppid, pgid] = line.trim().split(/\s+/).map(Number);
    if (!Number.isFinite(pid) || !Number.isFinite(ppid)) continue;
    if (pid === process.pid) ownGroup = pgid;
    const list = children.get(ppid) ?? [];
    list.push({ pid, pgid });
    children.set(ppid, list);
  }
  // Without our own group we cannot tell a tool group from ours: kill pids only.
  if (ownGroup === undefined) ownGroup = -1;
  const pids: number[] = [];
  const candidateGroups = new Set<number>();
  const queue = [root];
  while (queue.length > 0) {
    for (const entry of children.get(queue.shift()!) ?? []) {
      pids.push(entry.pid);
      if (ownGroup !== -1 && Number.isFinite(entry.pgid) && entry.pgid > 1 && entry.pgid !== ownGroup) candidateGroups.add(entry.pgid);
      queue.push(entry.pid);
    }
  }
  // A whole group is killed only when every member in the snapshot is a descendant
  // (that also catches members that will fork later); otherwise just the known pids.
  const descendants = new Set(pids);
  const members = new Map<number, number[]>();
  for (const list of children.values()) {
    for (const entry of list) {
      if (!candidateGroups.has(entry.pgid)) continue;
      const group = members.get(entry.pgid) ?? [];
      group.push(entry.pid);
      members.set(entry.pgid, group);
    }
  }
  const groups = [...candidateGroups].filter((group) => (members.get(group) ?? []).every((pid) => descendants.has(pid)));
  for (const group of groups) {
    try {
      process.kill(-group, "SIGKILL");
    } catch {
      // Already gone.
    }
  }
  for (const pid of pids) {
    try {
      process.kill(pid, "SIGKILL");
    } catch {
      // Already gone.
    }
  }
}

/** Harness processes still alive, killed if the plugin process is torn down. */
const liveChildren = new Set<ReturnType<typeof spawnProcess>>();

process.on("exit", () => {
  for (const child of liveChildren) {
    try {
      child.kill("SIGKILL");
    } catch {
      // Already gone.
    }
  }
});
