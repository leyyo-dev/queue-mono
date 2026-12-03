import { describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { readdirSync, readFileSync } from 'node:fs';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';

/** The packages the package.json of this package names, by section. */
const manifest = JSON.parse(
  readFileSync(new URL('../package.json', import.meta.url), 'utf8'),
) as Record<string, Record<string, string> | undefined>;

/** The TypeScript files under `dir`, recursively. */
function sourcesOf(dir: string): string[] {
  return readdirSync(dir, { withFileTypes: true }).flatMap((entry) => {
    const path = join(dir, entry.name);
    if (entry.isDirectory()) {
      return sourcesOf(path);
    }
    return entry.name.endsWith('.ts') ? [path] : [];
  });
}

describe('the package', () => {
  test('[queue-t271] never depends on @leyyo/app-infra, in no section, and its code never imports it', () => {
    for (const section of [
      'dependencies',
      'peerDependencies',
      'optionalDependencies',
      'devDependencies',
    ]) {
      assert.equal(manifest[section]?.['@leyyo/app-infra'], undefined, section);
    }
    const sources = sourcesOf(fileURLToPath(new URL('../src', import.meta.url)));
    assert.ok(sources.length > 0);
    for (const file of sources) {
      assert.equal(readFileSync(file, 'utf8').includes('@leyyo/app-infra'), false, file);
    }
  });
});
