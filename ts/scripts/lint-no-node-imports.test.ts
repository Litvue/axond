import assert from "node:assert/strict";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

import {
  extractModuleSpecifiers,
  findNodeImportViolations,
  formatViolations,
  isNodeBuiltin,
} from "./lint-no-node-imports.ts";

const TS_ROOT = resolve(dirname(fileURLToPath(import.meta.url)), "..");

test("all host-agnostic and worker packages in this repo stay free of Node built-in imports", async () => {
  const violations = await findNodeImportViolations(TS_ROOT);
  assert.deepEqual(violations, [], formatViolations(violations));
});

test("catches node: and bare Node built-in imports across extension, worker, and transitive cli files", async () => {
  const root = await mkdtemp(join(tmpdir(), "axond-web-lint-"));
  try {
    await mkdir(join(root, "packages/gateway/src"), { recursive: true });
    await mkdir(join(root, "packages/tokens/src"), { recursive: true });
    await mkdir(join(root, "packages/worker/src"), { recursive: true });
    await mkdir(join(root, "packages/cli/src"), { recursive: true });

    await writeFile(
      join(root, "packages/gateway/src/bare.ts"),
      'import { readFileSync } from "fs";\nexport const x = readFileSync;\n',
    );
    await writeFile(
      join(root, "packages/tokens/src/crypto.ts"),
      'import { createHmac } from "node:crypto";\nexport const h = createHmac;\n',
    );
    await writeFile(
      join(root, "packages/worker/src/index.ts"),
      'import { shared } from "../../cli/src/shared.ts";\nexport { shared };\n',
    );
    await writeFile(
      join(root, "packages/cli/src/shared.ts"),
      'export async function shared() { return import("node:os"); }\n',
    );
    await writeFile(
      join(root, "packages/cli/src/cli-only.ts"),
      'import { readFile } from "node:fs/promises";\nexport { readFile };\n',
    );
    await writeFile(
      join(root, "packages/gateway/src/comments.ts"),
      '// Never import "node:fs" here.\n/* require("crypto") in prose */\nexport const note = "node:http";\n',
    );

    const violations = await findNodeImportViolations(root);
    assert.deepEqual(
      violations.map((v) => ({ file: v.file, line: v.line, specifier: v.specifier, via: v.via })),
      [
        {
          file: "packages/cli/src/shared.ts",
          line: 1,
          specifier: "node:os",
          via: ["packages/worker/src/index.ts"],
        },
        {
          file: "packages/gateway/src/bare.ts",
          line: 1,
          specifier: "fs",
          via: undefined,
        },
        {
          file: "packages/tokens/src/crypto.ts",
          line: 1,
          specifier: "node:crypto",
          via: undefined,
        },
      ],
    );
    const formatted = formatViolations(violations);
    assert.match(formatted, /reached from packages\/worker\/src\/index\.ts/);
    assert.match(formatted, /fix: use Web Standard APIs/);
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("recognizes node: specifiers, bare builtins, and subpath builtins without flagging npm packages", () => {
  assert.equal(isNodeBuiltin("node:sqlite"), true);
  assert.equal(isNodeBuiltin("fs"), true);
  assert.equal(isNodeBuiltin("fs/promises"), true);
  assert.equal(isNodeBuiltin("crypto"), true);
  assert.equal(isNodeBuiltin("hono"), false);
  assert.equal(isNodeBuiltin("pg"), false);
  assert.equal(isNodeBuiltin("@axond/sdk"), false);

  const specs = extractModuleSpecifiers(
    [
      'import { Hono } from "hono";',
      'export * from "path";',
      'import "node:url";',
      'const m = await import("buffer");',
      'const c = require("net");',
      'const notImport = obj.require("fs");',
      '// import "node:http";',
    ].join("\n"),
  );
  assert.deepEqual(
    specs.map((s) => s.specifier),
    ["hono", "path", "node:url", "buffer", "net"],
  );
});
