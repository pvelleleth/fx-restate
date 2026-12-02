import { execFileSync } from "node:child_process";
import { copyFile, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const root = fileURLToPath(new URL("../", import.meta.url));
const pkg = JSON.parse(await readFile(join(root, "package.json"), "utf8"));
const harness = "@restatedev/restate-sdk-testcontainers";
const consumer = await mkdtemp(join(tmpdir(), "fx-restate-consumer-"));
try {
  let filename;
  if (process.argv[2]) {
    filename = "candidate.tgz";
    await copyFile(resolve(process.argv[2]), join(consumer, filename));
  } else {
    [{ filename }] = JSON.parse(execFileSync("npm", ["pack", "--json", "--pack-destination", consumer], { cwd: root, encoding: "utf8" }));
  }
  await writeFile(join(consumer, "package.json"), JSON.stringify({
    name: "pack-smoke-consumer", private: true, type: "module",
    dependencies: { [pkg.name]: `file:./${filename}`, libfx: pkg.peerDependencies.libfx, [harness]: pkg.devDependencies[harness] },
  }));
  await copyFile(join(root, "tests/consumer/turn.mjs"), join(consumer, "turn.mjs"));
  execFileSync("npm", ["install", "--ignore-scripts", "--prefer-offline", "--no-audit", "--no-fund"], { cwd: consumer, stdio: "inherit" });
  // Run node:test in this process: killing a --test runner can orphan its worker and containers.
  execFileSync(process.execPath, ["turn.mjs"], { cwd: consumer, stdio: "inherit", timeout: 180000, killSignal: "SIGKILL" });
} finally {
  await rm(consumer, { recursive: true, force: true });
}
