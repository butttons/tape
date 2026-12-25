// tape-sync: injects pinned tape rules once per session on before_agent_start
// and indexes local Pi sessions into tape on session_shutdown.
// @ts-nocheck

import { execFileSync, spawn } from "node:child_process";
import { existsSync } from "node:fs";
import { homedir } from "node:os";
import { join } from "node:path";

function resolveTapeBin(): string {
  const candidates = [
    join(homedir(), ".cargo", "bin", "tape"),
    join(homedir(), ".local", "bin", "tape"),
  ];
  for (const p of candidates) {
    if (existsSync(p)) return p;
  }
  return "tape";
}

function triggerTapeSync(): void {
  try {
    const child = spawn(resolveTapeBin(), ["sync", "--local"], {
      stdio: "ignore",
      detached: true,
    });
    child.on("error", () => {});
    child.unref();
  } catch {
    // Best-effort background sync; never fail session shutdown.
  }
}

function readPinnedRules(cwd?: string): string {
  try {
    const args = ["context", "--hook", "plain", "--no-sync"];
    if (cwd) args.push("--cwd", cwd);
    return execFileSync(resolveTapeBin(), args, {
      encoding: "utf8",
      timeout: 1500,
      stdio: ["ignore", "pipe", "ignore"],
    }).trim();
  } catch {
    return "";
  }
}

function readScopedRules(cwd?: string, toolName?: string, filePath?: string): string[] {
  try {
    const args = ["context", "--scoped-only", "--hook", "plain", "--no-sync"];
    if (cwd) args.push("--cwd", cwd);
    if (filePath) args.push("--files", filePath);
    if (toolName) args.push("--tools", toolName.toLowerCase());
    const out = execFileSync(resolveTapeBin(), args, {
      encoding: "utf8",
      timeout: 1000,
      stdio: ["ignore", "pipe", "ignore"],
    }).trim();
    if (!out) return [];
    return out
      .split("\n")
      .map((line) => line.trim())
      .filter((line) => line.startsWith("- "));
  } catch {
    return [];
  }
}

export default function (pi) {
  let injected = false;
  let rules = "";
  let seenJitRules = new Set<string>();

  pi.on("session_start", () => {
    injected = false;
    rules = "";
    seenJitRules = new Set<string>();
  });

  pi.on("before_agent_start", (event, ctx) => {
    if (!injected) {
      injected = true;
      rules = readPinnedRules(ctx?.cwd);
    }
    if (!rules) return;
    return {
      systemPrompt: `${event.systemPrompt}\n\n${rules}`,
    };
  });

  pi.on("tool_call", (event, ctx) => {
    try {
      const toolName =
        typeof event?.toolName === "string" ? event.toolName.trim() : "";
      const input = event?.input ?? {};
      const filePath =
        input.file_path ?? input.path ?? input.Path ?? input.TargetFile ?? "";
      if (!toolName && !filePath) return;

      const lines = readScopedRules(
        ctx?.cwd,
        toolName || undefined,
        typeof filePath === "string" && filePath ? filePath : undefined,
      );
      const fresh = lines.filter((line) => !seenJitRules.has(line));
      if (fresh.length === 0) return;

      for (const line of fresh) seenJitRules.add(line);
      const msg = `Pinned rules (tape):\n${fresh.join("\n")}`;
      if (typeof pi.sendMessage === "function") {
        pi.sendMessage(
          { customType: "tape-jit-rules", content: msg, display: true },
          { triggerTurn: false },
        );
      } else if (typeof ctx?.ui?.notify === "function") {
        ctx.ui.notify(msg, "info");
      }
    } catch {
      // Best-effort JIT rule injection; bounded to a 1s timeout and never fails the tool.
    }
  });

  pi.on("session_shutdown", () => {
    triggerTapeSync();
  });
}
