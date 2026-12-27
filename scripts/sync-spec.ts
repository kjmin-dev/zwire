// Synchronizes `spec/conformance.json` into the packaged Rust facade test directory
// (`rust/crates/zwire/tests/conformance.json`) and validates spec JSON files.
//
//   node ./scripts/sync-spec.ts          copy spec/conformance.json -> rust/crates/zwire/tests/conformance.json
//   node ./scripts/sync-spec.ts --check  verify files parse cleanly and have zero drift

import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const ROOT_DIR = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const SOURCE_SPEC = path.join(ROOT_DIR, 'spec', 'conformance.json');
const SCHEMA_PATH = path.join(ROOT_DIR, 'spec', 'wire.schema.json');
const PROTOCOL_DOC = path.join(ROOT_DIR, 'spec', 'protocol.md');
const RUST_COPY = path.join(ROOT_DIR, 'rust', 'crates', 'zwire', 'tests', 'conformance.json');

function normalizeLf(text: string): string {
  return text.replaceAll('\r\n', '\n');
}

function validateSpecFiles(): string {
  if (!fs.existsSync(PROTOCOL_DOC)) {
    throw new Error('Missing spec/protocol.md');
  }
  const protocolDoc = fs.readFileSync(PROTOCOL_DOC, 'utf8');
  if (!protocolDoc.includes('(v5)')) {
    throw new Error('spec/protocol.md header does not match conformance version v5');
  }
  const schemaRaw = fs.readFileSync(SCHEMA_PATH, 'utf8');
  const schema = JSON.parse(schemaRaw) as { $defs?: Record<string, unknown> };
  if (
    schema.$defs === undefined ||
    schema.$defs.StatePatch === undefined ||
    schema.$defs.WireFrame === undefined
  ) {
    throw new Error(
      'spec/wire.schema.json is missing expected $defs.StatePatch or $defs.WireFrame definition',
    );
  }

  const specRaw = fs.readFileSync(SOURCE_SPEC, 'utf8');
  const spec = JSON.parse(specRaw) as {
    version?: number;
    collectionTransaction?: { initial?: unknown[] };
    bridgeReplay?: { steps?: unknown[] };
    optimisticRebaseCases?: unknown[];
    stmDraftCases?: unknown[];
    collectionTopKCases?: unknown[];
    wireFixtures?: Record<string, string>;
    v5WireFixtures?: Record<string, string>;
    v5DeltaFixtures?: Record<string, string>;
    invalidStatePatches?: string[];
    invalidWireFrames?: string[];
    checkpoints?: string[];
    invalidCheckpoints?: string[];
    invalidCollectionPatches?: string[];
    errorRecoveryDiamond?: { depth?: number; modulo?: number };
    differentialFuzz?: { seed?: number; steps?: number; expectedTraceHash?: string };
  };
  if (spec.version !== 5) {
    throw new Error(`Unexpected spec/conformance.json version: ${String(spec.version)}`);
  }
  if (
    !Array.isArray(spec.optimisticRebaseCases) ||
    !Array.isArray(spec.stmDraftCases) ||
    !Array.isArray(spec.collectionTopKCases) ||
    !Array.isArray(spec.collectionTransaction?.initial) ||
    !Array.isArray(spec.bridgeReplay?.steps) ||
    spec.wireFixtures === undefined ||
    spec.v5WireFixtures === undefined ||
    !Array.isArray(spec.invalidStatePatches) ||
    !Array.isArray(spec.invalidWireFrames) ||
    !Array.isArray(spec.checkpoints) ||
    !Array.isArray(spec.invalidCheckpoints) ||
    spec.errorRecoveryDiamond?.depth === undefined ||
    spec.differentialFuzz?.steps === undefined ||
    typeof spec.differentialFuzz.expectedTraceHash !== 'string'
  ) {
    throw new Error('spec/conformance.json is missing required conformance sections');
  }
  const isValidPatch = (item: unknown): boolean => {
    if (!item || typeof item !== 'object' || Array.isArray(item)) return false;
    const obj = item as Record<string, unknown>;
    if (
      typeof obj.key !== 'string' ||
      obj.key.length < 1 ||
      typeof obj.txId !== 'string' ||
      obj.txId.length < 1 ||
      (obj.origin !== 'local' && obj.origin !== 'remote')
    ) {
      return false;
    }
    const op = Object.hasOwn(obj, 'op') ? obj.op : 'set';
    const keys = Object.keys(obj);
    if (op === 'set') {
      const allowed = Object.hasOwn(obj, 'op') ? 5 : 4;
      return keys.length === allowed && Object.hasOwn(obj, 'value');
    }
    if (op === 'delete') {
      return keys.length === 4;
    }
    if (op === 'fields') {
      const hasFields =
        Object.hasOwn(obj, 'fields') &&
        obj.fields !== null &&
        typeof obj.fields === 'object' &&
        !Array.isArray(obj.fields) &&
        Object.keys(obj.fields).length > 0;
      const hasDeletes =
        Object.hasOwn(obj, 'deletes') &&
        Array.isArray(obj.deletes) &&
        obj.deletes.length > 0 &&
        obj.deletes.every((d) => typeof d === 'string' && d.length > 0);
      if (!hasFields && !hasDeletes) return false;
      const expectedKeys = 4 + (Object.hasOwn(obj, 'fields') ? 1 : 0) + (Object.hasOwn(obj, 'deletes') ? 1 : 0);
      return keys.length === expectedKeys;
    }
    return false;
  };
  for (const [key, json] of Object.entries(spec.wireFixtures)) {
    const parsed: unknown = JSON.parse(json);
    if (typeof json !== 'string' || json.length === 0) {
      throw new Error(`spec/conformance.json wireFixtures.${key} must be a non-empty JSON string`);
    }
    if (key === 'statePatchesJson') {
      if (!Array.isArray(parsed) || !parsed.every(isValidPatch)) {
        throw new Error('spec/conformance.json wireFixtures.statePatchesJson violates StatePatch schema');
      }
    }
  }
  for (const [idx, badJson] of spec.invalidStatePatches.entries()) {
    const parsed: unknown = JSON.parse(badJson);
    if (Array.isArray(parsed) && parsed.every(isValidPatch)) {
      throw new Error(
        `spec/conformance.json invalidStatePatches[${idx}] unexpectedly passed StatePatch schema`,
      );
    }
  }
  for (const [key, json] of Object.entries(spec.v5WireFixtures)) {
    const parsed: unknown = JSON.parse(json);
    if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
      throw new Error(`spec/conformance.json v5WireFixtures.${key} must be a JSON object`);
    }
    const obj = parsed as Record<string, unknown>;
    if (obj.v !== 5 || typeof obj.type !== 'string') {
      throw new Error(`spec/conformance.json v5WireFixtures.${key} must have v=5 and string type`);
    }
  }
  for (const [idx, badJson] of spec.invalidWireFrames.entries()) {
    JSON.parse(badJson);
    if (typeof badJson !== 'string' || badJson.length === 0) {
      throw new Error(`spec/conformance.json invalidWireFrames[${idx}] must be non-empty JSON`);
    }
  }
  return specRaw;
}

function main(): void {
  const checkOnly = process.argv.includes('--check');
  const specRaw = validateSpecFiles();

  if (checkOnly) {
    if (!fs.existsSync(RUST_COPY)) {
      throw new Error(
        `Missing packaged Rust conformance copy at ${path.relative(ROOT_DIR, RUST_COPY)}. Run 'node ./scripts/sync-spec.ts'.`,
      );
    }
    const rustRaw = fs.readFileSync(RUST_COPY, 'utf8');
    if (normalizeLf(specRaw) !== normalizeLf(rustRaw)) {
      throw new Error(
        'rust/crates/zwire/tests/conformance.json drifted from spec/conformance.json. Run "node ./scripts/sync-spec.ts".',
      );
    }
    console.log(
      'spec check passed: protocol.md, wire.schema.json, conformance.json, and Rust copy are in sync.',
    );
    return;
  }

  fs.mkdirSync(path.dirname(RUST_COPY), { recursive: true });
  fs.writeFileSync(RUST_COPY, normalizeLf(specRaw), 'utf8');
  console.log('Synchronized spec/conformance.json -> rust/crates/zwire/tests/conformance.json');
}

main();
