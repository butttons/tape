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

export default function (pi) {
  let injected = false;
  let rules = "";

  pi.on("session_start", () => {
    injected = false;
    rules = "";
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

  pi.on("session_shutdown", () => {
    triggerTapeSync();
  });
}
