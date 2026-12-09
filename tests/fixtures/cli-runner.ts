import { main } from "../../src/cli.ts";
import { createBotRegistrationGuard } from "../../src/runtime/registration-guard.ts";

const accountHome = process.argv[2];
if (accountHome === undefined) {
  console.error("Test CLI runner requires an isolated account home");
  process.exitCode = 1;
} else {
  await main(process.argv.slice(3), {
    registrationGuardFactory: (options) => createBotRegistrationGuard({ ...options, accountHome }),
  }).catch((error) => {
    console.error(error instanceof Error ? error.message : "命令执行失败");
    process.exitCode = 1;
  });
}
