import { readFileSync, writeFileSync } from 'node:fs';

const pkgPath = new URL('../package.json', import.meta.url);
const outPath = new URL('../src/version.ts', import.meta.url);

const pkg = JSON.parse(readFileSync(pkgPath, 'utf8'));
if (typeof pkg.version !== 'string' || pkg.version.trim().length === 0) {
  throw new Error(`Invalid or missing "version" in ${pkgPath.pathname}`);
}
const version = pkg.version.trim();
const content =
  `// Auto-generated from package.json by scripts/gen-version.mjs. Do not edit.\n` +
  `export const TELEMETRY_SDK_VERSION = ${JSON.stringify(version)};\n`;

writeFileSync(outPath, content, 'utf8');
