import { mkdir, mkdtemp } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";

export type IsolatedHome = { path: string; temporaryDirectory: string };

export async function createIsolatedHome(prefix: string): Promise<IsolatedHome> {
  const path = await mkdtemp(join(tmpdir(), prefix));
  const temporaryDirectory = join(path, "tmp");
  await mkdir(temporaryDirectory);
  return { path, temporaryDirectory };
}

export function guardOptions(
  home: string,
  botLockDirectory: string,
  apiUrl = "http://127.0.0.1:12345",
  botToken = "local-fixture-token",
) {
  return { apiUrl, botToken, accountHome: home, botLockDirectory };
}
