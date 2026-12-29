import { test } from 'node:test';
import { execFileSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { names } from './helpers.mjs';

// Каждый процесс сервера обслуживает ровно одну территорию.
for (const region of Object.keys(names)) {
  test(region + ': одна пометка по ИЛ остаётся в очереди своей территории', () => {
    execFileSync(process.execPath, [fileURLToPath(new URL('./check-queue.mjs', import.meta.url)), region],
                 {timeout: 30000});
  });
}
