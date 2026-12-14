// tape-sync: automatically indexes local Pi sessions into tape on session
// shutdown, without blocking exit.
// @ts-nocheck

import { spawn } from "node:child_process";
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

export default function (pi) {
  pi.on("session_shutdown", () => {
    triggerTapeSync();
  });
}
