import { runWatchdog } from "./watchdog-program.ts";
import { runHostMergeSupervisor } from "../workspace/worktrunk-merge-supervisor.ts";

const args = process.argv.slice(2);
if (args[0] === "--host-merge-runner") {
  void runHostMergeSupervisor(args[1] ?? "").catch(error => {
    process.stderr.write(`${error instanceof Error ? error.message : String(error)}\n`);
    process.exitCode = 1;
  });
} else {
  runWatchdog(args);
}
