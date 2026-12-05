import { readdir, readFile, stat } from "node:fs/promises";
import { dirname, join, relative, resolve } from "node:path";
import { fileURLToPath } from "node:url";

export interface MonotonicClockViolation {
  file: string;
  line: number;
  detail: string;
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
      while (index < source.length && source[index] !== quote) {
        if (source[index] === "\\") {
          index += 1;
        }
        if (source[index] === "\n") {
          line += 1;
        }
        index += 1;
      }
      index += 1;
      tokens.push({ kind: "string", value: "", line: startLine });
      continue;
    }
    if (ch === "`") {
      const startLine = line;
      index += 1;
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
        index += 1;
      }
      tokens.push({ kind: "string", value: "", line: startLine });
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

function isDateNowCall(tokens: readonly Token[], i: number): boolean {
  return (
    tokens[i]?.kind === "ident" &&
    tokens[i]!.value === "Date" &&
    tokens[i + 1]?.value === "." &&
    tokens[i + 2]?.kind === "ident" &&
    tokens[i + 2]!.value === "now" &&
    tokens[i + 3]?.value === "(" &&
    tokens[i + 4]?.value === ")"
  );
}

function isAddOrSub(tokens: readonly Token[], idx: number): boolean {
  const token = tokens[idx];
  if (!token || token.kind !== "punct") {
    return false;
  }
  if (token.value !== "+" && token.value !== "-") {
    return false;
  }
  const next = tokens[idx + 1];
  const prev = tokens[idx - 1];
  if (next?.kind === "punct" && (next.value === token.value || next.value === "=")) {
    return false;
  }
  if (prev?.kind === "punct" && prev.value === token.value) {
    return false;
  }
  return true;
}

function isDateParseCall(tokens: readonly Token[], i: number): boolean {
  return (
    tokens[i]?.kind === "ident" &&
    tokens[i]!.value === "Date" &&
    tokens[i + 1]?.value === "." &&
    tokens[i + 2]?.kind === "ident" &&
    tokens[i + 2]!.value === "parse" &&
    tokens[i + 3]?.value === "("
  );
}

function declarationTarget(
  tokens: readonly Token[],
  declIdx: number,
): { name: string; eqIdx: number } | null {
  const nameToken = tokens[declIdx + 1];
  if (!nameToken || nameToken.kind !== "ident") {
    return null;
  }
  let cursor = declIdx + 2;
  if (tokens[cursor]?.value === ":") {
    cursor += 1;
    let angle = 0;
    let paren = 0;
    let bracket = 0;
    while (cursor < tokens.length) {
      const value = tokens[cursor]!.value;
      if (value === "<") angle += 1;
      else if (value === ">" && angle > 0) angle -= 1;
      else if (value === "(") paren += 1;
      else if (value === ")" && paren > 0) paren -= 1;
      else if (value === "[") bracket += 1;
      else if (value === "]" && bracket > 0) bracket -= 1;
      else if (angle === 0 && paren === 0 && bracket === 0) {
        if (value === "=" && tokens[cursor + 1]?.value !== ">" && tokens[cursor + 1]?.value !== "=") {
          return { name: nameToken.value, eqIdx: cursor };
        }
        if (value === ";" || value === "{") {
          return null;
        }
      }
      cursor += 1;
    }
    return null;
  }
  if (tokens[cursor]?.value === "=" && tokens[cursor + 1]?.value !== "=") {
    return { name: nameToken.value, eqIdx: cursor };
  }
  return null;
}

export function checkMonotonicClockSource(file: string, source: string): MonotonicClockViolation[] {
  const tokens = tokenize(source);
  const violations: MonotonicClockViolation[] = [];
  const seen = new Set<string>();
  const add = (line: number, detail: string) => {
    const key = `${line}:${detail}`;
    if (!seen.has(key)) {
      seen.add(key);
      violations.push({ file, line, detail });
    }
  };

  // Block-scoped map of identifiers currently holding a `Date.now()` value
  // (null marks a local binding that shadows an outer wall-clock variable).
  const scopes: Array<Map<string, number | null>> = [new Map()];
  const lookupWallVar = (name: string): number | null => {
    for (let s = scopes.length - 1; s >= 0; s -= 1) {
      if (scopes[s]!.has(name)) {
        return scopes[s]!.get(name) ?? null;
      }
    }
    return null;
  };
  const setWallVar = (name: string, line: number | null) => {
    scopes[scopes.length - 1]!.set(name, line);
  };

  for (let i = 0; i < tokens.length; i += 1) {
    const token = tokens[i]!;
    if (token.kind === "punct") {
      if (token.value === "{") {
        scopes.push(new Map());
      } else if (token.value === "}" && scopes.length > 1) {
        scopes.pop();
      }
      continue;
    }

    if (token.kind === "ident" && (token.value === "const" || token.value === "let" || token.value === "var")) {
      const target = declarationTarget(tokens, i);
      if (target) {
        if (isDateNowCall(tokens, target.eqIdx + 1)) {
          setWallVar(target.name, tokens[target.eqIdx + 1]!.line);
        } else {
          setWallVar(target.name, null);
        }
      }
      continue;
    }

    if (isDateNowCall(tokens, i)) {
      const line = token.line;
      const subtractsParsedEpoch = tokens[i + 5]?.value === "-" && isDateParseCall(tokens, i + 6);
      if (isAddOrSub(tokens, i - 1) || (isAddOrSub(tokens, i + 5) && !subtractsParsedEpoch)) {
        add(line, "Date.now() used directly in duration/deadline arithmetic");
      }
      if (
        i >= 2 &&
        tokens[i - 1]?.value === "=" &&
        tokens[i - 2]?.kind === "ident" &&
        tokens[i - 3]?.value !== "?" &&
        tokens[i - 3]?.value !== "." &&
        tokens[i - 3]?.value !== "=" &&
        tokens[i - 3]?.value !== "!"
      ) {
        const prevWord = tokens[i - 3]?.value;
        const isParamDefault = prevWord === "," || prevWord === "(" || prevWord === ":";
        if (!isParamDefault) {
          setWallVar(tokens[i - 2]!.value, line);
        }
      }
      continue;
    }

    if (token.kind !== "ident") {
      continue;
    }
    if (tokens[i - 1]?.value === "." || tokens[i + 1]?.value === ":") {
      continue;
    }
    const assignedLine = lookupWallVar(token.value);
    if (assignedLine === null) {
      continue;
    }
    const subtractsParsedEpoch = tokens[i + 1]?.value === "-" && isDateParseCall(tokens, i + 2);
    if (isAddOrSub(tokens, i - 1) || (isAddOrSub(tokens, i + 1) && !subtractsParsedEpoch)) {
      add(
        token.line,
        `wall-clock variable \`${token.value}\` (from Date.now() at line ${assignedLine}) used in duration/deadline arithmetic`,
      );
    }
  }

  return violations.sort((a, b) => a.line - b.line);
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

export async function findMonotonicClockViolations(tsRoot: string): Promise<MonotonicClockViolation[]> {
  const packagesDir = join(tsRoot, "packages");
  const packageEntries = await readdir(packagesDir, { withFileTypes: true });
  const files: string[] = [];
  for (const entry of packageEntries) {
    if (!entry.isDirectory()) {
      continue;
    }
    const srcDir = join(packagesDir, entry.name, "src");
    try {
      const info = await stat(srcDir);
      if (info.isDirectory()) {
        await collectFiles(srcDir, files);
      }
    } catch {
      continue;
    }
  }
  files.sort();

  const violations: MonotonicClockViolation[] = [];
  for (const file of files) {
    const rel = relative(tsRoot, file).replaceAll("\\", "/");
    const source = await readFile(file, "utf8");
    violations.push(...checkMonotonicClockSource(rel, source));
  }
  return violations;
}

export function formatMonotonicClockViolations(violations: readonly MonotonicClockViolation[]): string {
  return violations
    .map(
      (v) =>
        `${v.file}:${v.line}: ${v.detail}\n` +
        "  fix: use performance.now() for elapsed durations and deadlines (Date.now() can step backward on wall-clock adjustments); reserve Date.now() for Unix epoch timestamps",
    )
    .join("\n");
}

const isMain = process.argv[1] !== undefined && resolve(process.argv[1]) === fileURLToPath(import.meta.url);
if (isMain) {
  const tsRoot = resolve(dirname(fileURLToPath(import.meta.url)), "..");
  const violations = await findMonotonicClockViolations(tsRoot);
  if (violations.length > 0) {
    process.stderr.write(`Monotonic clock check failed:\n${formatMonotonicClockViolations(violations)}\n`);
    process.exit(1);
  }
}
