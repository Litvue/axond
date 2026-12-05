import { readdir, readFile, stat } from "node:fs/promises";
import { builtinModules } from "node:module";
import { dirname, join, relative, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const NODE_HOST_PACKAGES = new Set(["cli"]);

const BARE_NODE_BUILTINS = new Set<string>();
for (const name of builtinModules) {
  const bare = name.startsWith("node:") ? name.slice("node:".length) : name;
  BARE_NODE_BUILTINS.add(bare);
  const slash = bare.indexOf("/");
  if (slash > 0) {
    BARE_NODE_BUILTINS.add(bare.slice(0, slash));
  }
}

export interface NodeImportViolation {
  file: string;
  line: number;
  specifier: string;
  via?: readonly string[];
}

export function isNodeBuiltin(specifier: string): boolean {
  if (specifier.startsWith("node:")) {
    return true;
  }
  if (BARE_NODE_BUILTINS.has(specifier)) {
    return true;
  }
  const slash = specifier.indexOf("/");
  return slash > 0 && BARE_NODE_BUILTINS.has(specifier.slice(0, slash));
}

interface Token {
  kind: "ident" | "string" | "punct";
  value: string;
  line: number;
}

function tokenize(source: string): Token[] {
  const tokens: Token[] = [];
  let index = 0;
  let line = 1;
  while (index < source.length) {
    const ch = source[index]!;
    if (ch === "\n") {
      line += 1;
      index += 1;
      continue;
    }
    if (ch === " " || ch === "\t" || ch === "\r") {
      index += 1;
      continue;
    }
    if (ch === "/" && source[index + 1] === "/") {
      index += 2;
      while (index < source.length && source[index] !== "\n") {
        index += 1;
      }
      continue;
    }
    if (ch === "/" && source[index + 1] === "*") {
      index += 2;
      while (index < source.length && !(source[index] === "*" && source[index + 1] === "/")) {
        if (source[index] === "\n") {
          line += 1;
        }
        index += 1;
      }
      index += 2;
      continue;
    }
    if (ch === '"' || ch === "'") {
      const quote = ch;
      const startLine = line;
      index += 1;
      let value = "";
      while (index < source.length && source[index] !== quote) {
        if (source[index] === "\\") {
          index += 1;
          if (index < source.length) {
            if (source[index] === "\n") {
              line += 1;
            }
            value += source[index]!;
            index += 1;
          }
          continue;
        }
        if (source[index] === "\n") {
          line += 1;
        }
        value += source[index]!;
        index += 1;
      }
      index += 1;
      tokens.push({ kind: "string", value, line: startLine });
      continue;
    }
    if (ch === "`") {
      const startLine = line;
      index += 1;
      let value = "";
      let interpolated = false;
      let depth = 0;
      while (index < source.length) {
        const cur = source[index]!;
        if (cur === "\\" && depth === 0) {
          index += 2;
          continue;
        }
        if (cur === "\n") {
          line += 1;
        }
        if (cur === "$" && source[index + 1] === "{") {
          interpolated = true;
          depth += 1;
          index += 2;
          continue;
        }
        if (depth > 0) {
          if (cur === "{") {
            depth += 1;
          } else if (cur === "}") {
            depth -= 1;
          }
          index += 1;
          continue;
        }
        if (cur === "`") {
          index += 1;
          break;
        }
        value += cur;
        index += 1;
      }
      if (!interpolated) {
        tokens.push({ kind: "string", value, line: startLine });
      }
      continue;
    }
    if (/[A-Za-z_$]/.test(ch)) {
      const start = index;
      index += 1;
      while (index < source.length && /[A-Za-z0-9_$]/.test(source[index]!)) {
        index += 1;
      }
      tokens.push({ kind: "ident", value: source.slice(start, index), line });
      continue;
    }
    tokens.push({ kind: "punct", value: ch, line });
    index += 1;
  }
  return tokens;
}

export function extractModuleSpecifiers(source: string): Array<{ specifier: string; line: number }> {
  const tokens = tokenize(source);
  const found: Array<{ specifier: string; line: number }> = [];
  for (let i = 0; i < tokens.length; i += 1) {
    const token = tokens[i]!;
    const prev = i > 0 ? tokens[i - 1] : undefined;
    if (token.kind !== "ident" || prev?.value === ".") {
      continue;
    }
    if (token.value === "import" || token.value === "require") {
      const next = tokens[i + 1];
      const arg = tokens[i + 2];
      if (next?.kind === "punct" && next.value === "(" && arg?.kind === "string") {
        found.push({ specifier: arg.value, line: arg.line });
        continue;
      }
      if (token.value === "import" && next?.kind === "string") {
        found.push({ specifier: next.value, line: next.line });
        continue;
      }
    }
    if (token.value === "import" || token.value === "export") {
      let j = i + 1;
      let braceDepth = 0;
      while (j < tokens.length) {
        const cur = tokens[j]!;
        if (cur.kind === "punct" && cur.value === "{") {
          braceDepth += 1;
        } else if (cur.kind === "punct" && cur.value === "}") {
          braceDepth = Math.max(0, braceDepth - 1);
        } else if (braceDepth === 0 && cur.kind === "ident" && cur.value === "from") {
          const spec = tokens[j + 1];
          if (spec?.kind === "string") {
            found.push({ specifier: spec.value, line: spec.line });
          }
          break;
        } else if (braceDepth === 0 && cur.kind === "punct" && (cur.value === ";" || cur.value === "=")) {
          break;
        } else if (
          braceDepth === 0 &&
          cur.kind === "ident" &&
          (cur.value === "function" || cur.value === "class" || cur.value === "const" || cur.value === "let" || cur.value === "var" || cur.value === "interface")
        ) {
          break;
        }
        j += 1;
      }
    }
  }
  return found;
}

function isProductionSource(name: string): boolean {
  return (
    name.endsWith(".ts") &&
    !name.endsWith(".test.ts") &&
    !name.endsWith("-test-fixtures.ts") &&
    !name.endsWith(".integration.ts")
  );
}

async function collectFiles(directory: string, out: string[]): Promise<void> {
  const entries = await readdir(directory, { withFileTypes: true });
  for (const entry of entries) {
    const full = join(directory, entry.name);
    if (entry.isDirectory()) {
      await collectFiles(full, out);
      continue;
    }
    if (isProductionSource(entry.name)) {
      out.push(full);
    }
  }
}

async function resolveRelativeTs(fromFile: string, specifier: string): Promise<string | null> {
  const base = resolve(dirname(fromFile), specifier);
  const candidates = base.endsWith(".ts") ? [base] : [base, `${base}.ts`, join(base, "index.ts")];
  for (const candidate of candidates) {
    try {
      const info = await stat(candidate);
      if (info.isFile()) {
        return candidate;
      }
    } catch {
      continue;
    }
  }
  return null;
}

export async function findNodeImportViolations(tsRoot: string): Promise<NodeImportViolation[]> {
  const packagesDir = join(tsRoot, "packages");
  const packageEntries = await readdir(packagesDir, { withFileTypes: true });
  const roots: string[] = [];
  for (const entry of packageEntries) {
    if (!entry.isDirectory() || NODE_HOST_PACKAGES.has(entry.name)) {
      continue;
    }
    const srcDir = join(packagesDir, entry.name, "src");
    try {
      const info = await stat(srcDir);
      if (info.isDirectory()) {
        await collectFiles(srcDir, roots);
      }
    } catch {
      continue;
    }
  }
  roots.sort();

  const violations: NodeImportViolation[] = [];
  const visited = new Set<string>();
  const queue: Array<{ file: string; chain: readonly string[] }> = roots.map((file) => ({ file, chain: [] }));

  while (queue.length > 0) {
    const current = queue.shift()!;
    if (visited.has(current.file)) {
      continue;
    }
    visited.add(current.file);
    const rel = relative(tsRoot, current.file).replaceAll("\\", "/");
    const text = await readFile(current.file, "utf8");
    for (const { specifier, line } of extractModuleSpecifiers(text)) {
      if (isNodeBuiltin(specifier)) {
        violations.push({
          file: rel,
          line,
          specifier,
          ...(current.chain.length > 0 ? { via: current.chain } : {}),
        });
        continue;
      }
      if (specifier.startsWith("./") || specifier.startsWith("../")) {
        const target = await resolveRelativeTs(current.file, specifier);
        if (target && !visited.has(target)) {
          queue.push({ file: target, chain: [...current.chain, rel] });
        }
      }
    }
  }

  return violations.sort((a, b) => a.file.localeCompare(b.file) || a.line - b.line);
}

export function formatViolations(violations: readonly NodeImportViolation[]): string {
  return violations
    .map((v) => {
      const via = v.via && v.via.length > 0 ? ` (reached from ${v.via.join(" -> ")})` : "";
      return (
        `${v.file}:${v.line}: imports Node built-in "${v.specifier}"${via}\n` +
        "  fix: use Web Standard APIs in host-agnostic/Worker packages, or keep Node-only code in packages/cli/src without importing it from non-CLI packages"
      );
    })
    .join("\n");
}

const isMain = process.argv[1] !== undefined && resolve(process.argv[1]) === fileURLToPath(import.meta.url);
if (isMain) {
  const tsRoot = resolve(dirname(fileURLToPath(import.meta.url)), "..");
  const violations = await findNodeImportViolations(tsRoot);
  if (violations.length > 0) {
    process.stderr.write(`Node built-in imports are forbidden in host-agnostic and Worker packages:\n${formatViolations(violations)}\n`);
    process.exit(1);
  }
}
