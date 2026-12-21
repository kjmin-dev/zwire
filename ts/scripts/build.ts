import { execFileSync } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';
import { TS_ROOT_DIR, WORKSPACE_PACKAGES } from './packages.ts';

const IS_WIN = process.platform === 'win32';

function resolveLocalBin(name: string): string {
  const binPath = path.join(TS_ROOT_DIR, 'node_modules', '.bin', IS_WIN ? `${name}.cmd` : name);
  if (!fs.existsSync(binPath)) {
    throw new Error(`${name} binary not found at ${binPath}`);
  }
  return binPath;
}

function cleanAll(): void {
  for (const pkg of WORKSPACE_PACKAGES) {
    fs.rmSync(pkg.distDir, { recursive: true, force: true });
  }
}

function main(): void {
  const cleanOnly = process.argv.includes('--clean');
  cleanAll();
  if (cleanOnly) return;

  const tsrsBin = resolveLocalBin('tsrs');
  for (const pkg of WORKSPACE_PACKAGES) {
    execFileSync(tsrsBin, ['-p', pkg.buildConfigPath], {
      cwd: TS_ROOT_DIR,
      stdio: 'inherit',
      shell: IS_WIN,
    });
  }

  const svelteDir = path.join(TS_ROOT_DIR, 'packages/adapters/svelte');
  for (const svelteFile of [
    'ScopeProvider.svelte',
    'HydrationBoundary.svelte',
    'DevtoolsPanel.svelte',
  ]) {
    fs.copyFileSync(
      path.join(svelteDir, 'src', svelteFile),
      path.join(svelteDir, 'dist', svelteFile),
    );
  }

  execFileSync(process.execPath, [path.join(TS_ROOT_DIR, 'scripts', 'rewrite-dts-extensions.ts')], {
    cwd: TS_ROOT_DIR,
    stdio: 'inherit',
  });
}

main();
