// dendrite capture extension for oh-my-pi (omp).
//
// On a terminal agent_end or session_shutdown, spawn the dendrite dispatcher
// with a locator-only payload plus fixed-shape persistence discriminators.
// Never blocks the session; failures are silent by design.
import { spawn } from "node:child_process";
import * as path from "node:path";
import * as os from "node:os";

const CAPTURE_BIN = process.env.DENDRITE_CAPTURE_BIN
  || path.join(os.homedir(), "Library/Application Support/dendrite/runtimes/current/venv/bin/dendrite-capture-dispatch");
const SPOOL_DIR = process.env.DENDRITE_CAPTURE_SPOOL
  || path.join(os.homedir(), ".local/state/dendrite/capture-spool");
const RAW_SPOOL_DIR = process.env.DENDRITE_RAW_CAPTURE_SPOOL
  || path.join(os.homedir(), ".local/state/dendrite/raw-capture-spool");

type UnknownRecord = Record<string, unknown>;

const asRecord = (value: unknown): UnknownRecord | undefined => {
  return value && typeof value === "object" ? value as UnknownRecord : undefined;
};

const booleanOf = (value: unknown): boolean | undefined => {
  return typeof value === "boolean" ? value : undefined;
};

const stringOf = (value: unknown): string => {
  return typeof value === "string" ? value : "";
};

const callBoolean = (target: UnknownRecord | undefined, name: string): boolean | undefined => {
  const fn = target?.[name];
  if (typeof fn !== "function") return undefined;
  try {
    return booleanOf((fn as () => unknown).call(target));
  } catch {
    return undefined;
  }
};

const sessionManagerOf = (ctx: unknown): UnknownRecord | undefined => {
  return asRecord(asRecord(ctx)?.sessionManager);
};

const sessionIdOf = (ctx: unknown): string => {
  const manager = sessionManagerOf(ctx);
  const fn = manager?.getSessionId;
  if (typeof fn !== "function") return "";
  try {
    return stringOf((fn as () => unknown).call(manager));
  } catch {
    return "";
  }
};

const sessionFileOf = (ctx: unknown): string => {
  const manager = sessionManagerOf(ctx);
  const fn = manager?.getSessionFile;
  if (typeof fn !== "function") return "";
  try {
    return stringOf((fn as () => unknown).call(manager));
  } catch {
    return "";
  }
};

const sessionOnDisk = (ctx: unknown): boolean | undefined => {
  const manager = sessionManagerOf(ctx);
  return callBoolean(manager, "isSessionConfirmedOnDisk") ?? callBoolean(manager, "isSessionOnDisk");
};

const entriesOf = (ctx: unknown): unknown[] | undefined => {
  const manager = sessionManagerOf(ctx);
  const fn = manager?.getEntries;
  if (typeof fn !== "function") return undefined;
  try {
    const entries = (fn as () => unknown).call(manager);
    return Array.isArray(entries) ? entries : undefined;
  } catch {
    return undefined;
  }
};

const zeroTurnOf = (event: unknown, ctx: unknown): boolean | undefined => {
  const entries = entriesOf(ctx);
  if (entries) {
    return !entries.some((entry) => {
      const record = asRecord(entry);
      const message = asRecord(record?.message);
      return record?.type === "message" && message?.role === "assistant";
    });
  }
  const eventRecord = asRecord(event);
  const messages = Array.isArray(eventRecord?.messages) ? eventRecord.messages : undefined;
  if (!messages) return undefined;
  return !messages.some((message) => asRecord(message)?.role === "assistant");
};

const agentKindOf = (ctx: unknown): string | undefined => {
  const kind = stringOf(asRecord(asRecord(ctx)?.agent)?.kind);
  return kind === "main" || kind === "sub" ? kind : undefined;
};

const invocationModeOf = (ctx: unknown): string | undefined => {
  const mode = stringOf(asRecord(ctx)?.mode);
  return mode === "tui" || mode === "rpc" || mode === "json" || mode === "print" ? mode : undefined;
};

const sessionPersistenceOf = (ctx: unknown, sessionFile: string, onDisk: boolean | undefined): string | undefined => {
  if (onDisk === true) return "durable";
  if (!sessionFile && onDisk === false) return "in_memory";
  return undefined;
};

const dispatch = (hookEventName: string, event: unknown, ctx: unknown, terminal: boolean) => {
  const sessionId = sessionIdOf(ctx);
  if (!sessionId) return;
  const sessionFile = sessionFileOf(ctx);
  const onDisk = sessionOnDisk(ctx);
  const payload = JSON.stringify({
    hook_event_name: hookEventName,
    session_id: sessionId,
    transcript_path: sessionFile,
    agent_kind: agentKindOf(ctx),
    invocation_mode: invocationModeOf(ctx),
    session_persistence: sessionPersistenceOf(ctx, sessionFile, onDisk),
    session_file_exists_at_emit: onDisk,
    zero_turn: zeroTurnOf(event, ctx),
    terminal,
    timestamp: new Date().toISOString(),
  });
  try {
    const proc = spawn(
      CAPTURE_BIN,
      [
        "--provider", "omp",
        "--provider-runtime", "omp",
        "--project", "omp",
        "--transcript-spool", SPOOL_DIR,
        "--raw-spool", RAW_SPOOL_DIR,
        "--ingress-url", "http://127.0.0.1:18080",
        "--machine-id", process.env.DENDRITE_MACHINE_ID || "",
        "--allowed-root", path.join(os.homedir(), ".omp"),
      ],
      { stdio: ["pipe", "ignore", "ignore"], detached: true },
    );
    proc.on("error", () => {});
    proc.stdin.write(payload);
    proc.stdin.end();
    proc.unref();
  } catch {
    // never break the session on hook failure
  }
};

export default function dendriteCaptureExtension(pi: {
  on(event: string, handler: (event: unknown, ctx: unknown) => Promise<void>): void;
}) {
  pi.on("agent_end", async (event: unknown, ctx: unknown) => {
    const record = asRecord(event);
    if (booleanOf(record?.isTerminal) !== true) return;
    dispatch("agent_end", event, ctx, true);
  });

  pi.on("session_shutdown", async (event: unknown, ctx: unknown) => {
    dispatch("session_shutdown", event, ctx, true);
  });
}
