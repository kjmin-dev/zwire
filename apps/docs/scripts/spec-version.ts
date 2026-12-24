// The wire protocol version of the published specification. Titles, links, and the public path of
// the JSON artifacts derive from it, so the site follows `spec/` when the version changes.

import { readFileSync } from "node:fs";
import { join } from "node:path";

const conformance = JSON.parse(
  readFileSync(join(import.meta.dirname, "../../../spec/conformance.json"), "utf8"),
) as { version: number };

export const SPEC_VERSION = conformance.version;
export const SPEC_TITLE = `Wire Protocol v${SPEC_VERSION}`;
/** Public directory of `wire.schema.json` and `conformance.json`. */
export const SPEC_PATH = `/spec/v${SPEC_VERSION}`;
