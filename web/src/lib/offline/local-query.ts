import { create } from "@bufbuild/protobuf";
import { timestampFromDate } from "@bufbuild/protobuf/wkt";
import { extractMemoTags } from "@/lib/memo-ast";
import { getVisibilityName } from "@/lib/resource-names";
import { State } from "@/types/proto/api/common_pb";
import type { Memo } from "@/types/proto/api/memo_service_pb";
import { type UserStats, UserStats_MemoTypeStatsSchema, UserStatsSchema } from "@/types/proto/api/user_service_pb";

/**
 * Client-side CEL filter parser, evaluator, sorter, and stats aggregator for
 * the normalized local memo replica. Mirrors the filter schema in `filter/schema.go`
 * so search, tags, calendar, archived memos, and saved views work identically offline.
 */

type TokenKind =
  | "ident"
  | "string"
  | "number"
  | "boolean"
  | "null"
  | "lparen"
  | "rparen"
  | "lbracket"
  | "rbracket"
  | "comma"
  | "dot"
  | "op"
  | "eof";

interface Token {
  kind: TokenKind;
  value: string;
}

type Expr =
  | { type: "literal"; value: unknown }
  | { type: "ident"; name: string }
  | { type: "list"; items: Expr[] }
  | { type: "unary"; op: "!" | "-"; operand: Expr }
  | { type: "binary"; op: string; left: Expr; right: Expr }
  | { type: "call"; callee: string; target?: Expr; args: Expr[] };

function tokenize(input: string): Token[] {
  const tokens: Token[] = [];
  let i = 0;
  const n = input.length;

  while (i < n) {
    const ch = input[i];
    if (/\s/.test(ch)) {
      i++;
      continue;
    }

    // Two-character operators
    const two = input.slice(i, i + 2);
    if (two === "&&" || two === "||" || two === "==" || two === "!=" || two === "<=" || two === ">=") {
      tokens.push({ kind: "op", value: two });
      i += 2;
      continue;
    }

    // Single-character punctuation / operators
    if (ch === "(") {
      tokens.push({ kind: "lparen", value: ch });
      i++;
      continue;
    }
    if (ch === ")") {
      tokens.push({ kind: "rparen", value: ch });
      i++;
      continue;
    }
    if (ch === "[") {
      tokens.push({ kind: "lbracket", value: ch });
      i++;
      continue;
    }
    if (ch === "]") {
      tokens.push({ kind: "rbracket", value: ch });
      i++;
      continue;
    }
    if (ch === ",") {
      tokens.push({ kind: "comma", value: ch });
      i++;
      continue;
    }
    if (ch === ".") {
      tokens.push({ kind: "dot", value: ch });
      i++;
      continue;
    }
    if (ch === "!" || ch === "<" || ch === ">" || ch === "+" || ch === "-") {
      tokens.push({ kind: "op", value: ch });
      i++;
      continue;
    }

    // String literals ("..." or '...')
    if (ch === '"' || ch === "'") {
      const quote = ch;
      i++;
      let str = "";
      while (i < n && input[i] !== quote) {
        if (input[i] === "\\" && i + 1 < n) {
          i++;
          const esc = input[i];
          if (esc === "n") str += "\n";
          else if (esc === "r") str += "\r";
          else if (esc === "t") str += "\t";
          else if (esc === "u" && i + 4 < n) {
            const hex = input.slice(i + 1, i + 5);
            const code = Number.parseInt(hex, 16);
            if (!Number.isNaN(code)) {
              str += String.fromCharCode(code);
              i += 4;
            }
          } else {
            str += esc;
          }
        } else {
          str += input[i];
        }
        i++;
      }
      if (i >= n || input[i] !== quote) {
        throw new Error("Unterminated string literal in CEL filter");
      }
      i++;
      tokens.push({ kind: "string", value: str });
      continue;
    }

    // Numbers
    if (/[0-9]/.test(ch)) {
      const start = i;
      while (i < n && /[0-9.]/.test(input[i])) i++;
      tokens.push({ kind: "number", value: input.slice(start, i) });
      continue;
    }

    // Identifiers and keywords
    if (/[a-zA-Z_]/.test(ch)) {
      const start = i;
      while (i < n && /[a-zA-Z0-9_]/.test(input[i])) i++;
      const word = input.slice(start, i);
      if (word === "true" || word === "false") {
        tokens.push({ kind: "boolean", value: word });
      } else if (word === "null") {
        tokens.push({ kind: "null", value: word });
      } else if (word === "in") {
        tokens.push({ kind: "op", value: "in" });
      } else {
        tokens.push({ kind: "ident", value: word });
      }
      continue;
    }

    throw new Error(`Unexpected character in CEL filter: ${ch}`);
  }

  tokens.push({ kind: "eof", value: "" });
  return tokens;
}

class Parser {
  private pos = 0;
  constructor(private readonly tokens: Token[]) {}

  private peek(): Token {
    return this.tokens[this.pos];
  }

  private consume(): Token {
    return this.tokens[this.pos++];
  }

  private match(kind: TokenKind, value?: string): boolean {
    const tok = this.peek();
    if (tok.kind !== kind) return false;
    if (value !== undefined && tok.value !== value) return false;
    this.pos++;
    return true;
  }

  private expect(kind: TokenKind, value?: string): Token {
    const tok = this.peek();
    if (tok.kind !== kind || (value !== undefined && tok.value !== value)) {
      throw new Error(`Expected ${value ?? kind}, got ${tok.kind} (${tok.value})`);
    }
    return this.consume();
  }

  parse(): Expr {
    const expr = this.parseOr();
    this.expect("eof");
    return expr;
  }

  private parseOr(): Expr {
    let left = this.parseAnd();
    while (this.match("op", "||")) {
      left = { type: "binary", op: "||", left, right: this.parseAnd() };
    }
    return left;
  }

  private parseAnd(): Expr {
    let left = this.parseRelation();
    while (this.match("op", "&&")) {
      left = { type: "binary", op: "&&", left, right: this.parseRelation() };
    }
    return left;
  }

  private parseRelation(): Expr {
    let left = this.parseAdditive();
    const tok = this.peek();
    if (
      tok.kind === "op" &&
      (tok.value === "==" ||
        tok.value === "!=" ||
        tok.value === "<" ||
        tok.value === "<=" ||
        tok.value === ">" ||
        tok.value === ">=" ||
        tok.value === "in")
    ) {
      this.consume();
      const right = this.parseAdditive();
      left = { type: "binary", op: tok.value, left, right };
    }
    return left;
  }

  private parseAdditive(): Expr {
    let left = this.parseUnary();
    while (this.peek().kind === "op" && (this.peek().value === "+" || this.peek().value === "-")) {
      const op = this.consume().value;
      left = { type: "binary", op, left, right: this.parseUnary() };
    }
    return left;
  }

  private parseUnary(): Expr {
    if (this.match("op", "!")) {
      return { type: "unary", op: "!", operand: this.parseUnary() };
    }
    if (this.match("op", "-")) {
      return { type: "unary", op: "-", operand: this.parseUnary() };
    }
    return this.parsePostfix();
  }

  private parsePostfix(): Expr {
    let expr = this.parsePrimary();
    while (this.match("dot")) {
      const method = this.expect("ident").value;
      this.expect("lparen");
      const args: Expr[] = [];
      if (!this.match("rparen")) {
        do {
          args.push(this.parseOr());
        } while (this.match("comma"));
        this.expect("rparen");
      }
      expr = { type: "call", callee: method, target: expr, args };
    }
    return expr;
  }

  private parsePrimary(): Expr {
    const tok = this.peek();
    if (tok.kind === "string") {
      this.consume();
      return { type: "literal", value: tok.value };
    }
    if (tok.kind === "number") {
      this.consume();
      return { type: "literal", value: Number(tok.value) };
    }
    if (tok.kind === "boolean") {
      this.consume();
      return { type: "literal", value: tok.value === "true" };
    }
    if (tok.kind === "null") {
      this.consume();
      return { type: "literal", value: null };
    }
    if (tok.kind === "lparen") {
      this.consume();
      const inner = this.parseOr();
      this.expect("rparen");
      return inner;
    }
    if (tok.kind === "lbracket") {
      this.consume();
      const items: Expr[] = [];
      if (!this.match("rbracket")) {
        do {
          items.push(this.parseOr());
        } while (this.match("comma"));
        this.expect("rbracket");
      }
      return { type: "list", items };
    }
    if (tok.kind === "ident") {
      this.consume();
      if (this.match("lparen")) {
        const args: Expr[] = [];
        if (!this.match("rparen")) {
          do {
            args.push(this.parseOr());
          } while (this.match("comma"));
          this.expect("rparen");
        }
        return { type: "call", callee: tok.value, args };
      }
      return { type: "ident", name: tok.value };
    }
    throw new Error(`Unexpected token in CEL filter: ${tok.kind} (${tok.value})`);
  }
}

const parsedCache = new Map<string, Expr | null>();

/** Parses a CEL filter string, caching compiled ASTs. Returns undefined if the filter is unsupported or invalid. */
export function compileCELFilter(filter: string | undefined): Expr | undefined {
  const trimmed = filter?.trim() ?? "";
  if (!trimmed) return undefined;
  const cached = parsedCache.get(trimmed);
  if (cached !== undefined) return cached ?? undefined;
  try {
    const ast = new Parser(tokenize(trimmed)).parse();
    if (parsedCache.size > 200) parsedCache.clear();
    parsedCache.set(trimmed, ast);
    return ast;
  } catch {
    parsedCache.set(trimmed, null);
    return undefined;
  }
}

function memoTags(memo: Memo): string[] {
  if (memo.tags && memo.tags.length > 0) return memo.tags;
  return extractMemoTags(memo.content);
}

function memoTimestampSeconds(ts: { seconds: bigint } | undefined): number {
  return ts ? Number(ts.seconds) : 0;
}

function hasInlineImage(content: string): boolean {
  return /!\[[^\]]*\]\([^)]+\)/.test(content);
}

function hasTaskList(memo: Memo): boolean {
  if (memo.property?.hasTaskList !== undefined) return memo.property.hasTaskList;
  return /^\s*[-*+]\s+\[[ xX]\]/m.test(memo.content);
}

function hasIncompleteTasks(memo: Memo): boolean {
  if (memo.property?.hasIncompleteTasks !== undefined) return memo.property.hasIncompleteTasks;
  return /^\s*[-*+]\s+\[ \]/m.test(memo.content);
}

function hasLink(memo: Memo): boolean {
  if (memo.property?.hasLink !== undefined) return memo.property.hasLink;
  return /https?:\/\/|\[[^\]]+\]\([^)]+\)/.test(memo.content);
}

function hasCode(memo: Memo): boolean {
  if (memo.property?.hasCode !== undefined) return memo.property.hasCode;
  return /`[^`]+`/.test(memo.content);
}

function hasImage(memo: Memo): boolean {
  if (memo.property?.hasInlineImage) return true;
  if (memo.attachments.some((a) => (a.type ?? "").toLowerCase().startsWith("image/"))) return true;
  return hasInlineImage(memo.content);
}

function stripMarkdownEscapes(text: string): string {
  return text.replace(/\\([\\`*_{}[\]()#+\-.!>~|])/g, "$1");
}

function resolveField(memo: Memo, name: string, env: Record<string, unknown>): unknown {
  if (name in env) return env[name];
  switch (name) {
    case "content":
      return memo.content;
    case "name":
      return memo.name;
    case "creator":
      return memo.creator;
    case "created_ts":
    case "create_time":
    case "display_time":
      return memoTimestampSeconds(memo.createTime);
    case "updated_ts":
    case "update_time":
      return memoTimestampSeconds(memo.updateTime ?? memo.createTime);
    case "pinned":
      return Boolean(memo.pinned);
    case "visibility":
      return getVisibilityName(memo.visibility);
    case "space":
      return memo.space ? memo.space : null;
    case "parent":
      return memo.parent ? memo.parent : null;
    case "tags":
    case "tag":
      return memoTags(memo);
    case "has_task_list":
      return hasTaskList(memo);
    case "has_incomplete_tasks":
      return hasIncompleteTasks(memo);
    case "has_link":
      return hasLink(memo);
    case "has_code":
      return hasCode(memo);
    case "has_location":
      return Boolean(memo.location);
    case "has_attachments":
      return memo.attachments.length > 0;
    case "has_image":
      return hasImage(memo);
    case "now":
      return Math.floor(Date.now() / 1000);
    default:
      return undefined;
  }
}

function parseTimestampValue(value: unknown): number {
  if (typeof value === "number") return value;
  if (typeof value === "string") {
    const parsed = Date.parse(value);
    return Number.isNaN(parsed) ? Number(value) : Math.floor(parsed / 1000);
  }
  return 0;
}

function evaluate(expr: Expr, memo: Memo, env: Record<string, unknown>): unknown {
  switch (expr.type) {
    case "literal":
      return expr.value;
    case "ident":
      return resolveField(memo, expr.name, env);
    case "list":
      return expr.items.map((item) => evaluate(item, memo, env));
    case "unary": {
      const val = evaluate(expr.operand, memo, env);
      if (expr.op === "!") return !val;
      if (expr.op === "-") return -Number(val);
      return val;
    }
    case "binary": {
      if (expr.op === "&&") return Boolean(evaluate(expr.left, memo, env)) && Boolean(evaluate(expr.right, memo, env));
      if (expr.op === "||") return Boolean(evaluate(expr.left, memo, env)) || Boolean(evaluate(expr.right, memo, env));

      // `tag in ["a", "b"]` checks whether the memo has any listed tag.
      if (expr.op === "in") {
        const left = evaluate(expr.left, memo, env);
        const right = evaluate(expr.right, memo, env);
        if (expr.left.type === "ident" && (expr.left.name === "tag" || expr.left.name === "tags")) {
          const memoTagList = Array.isArray(left) ? (left as string[]) : [];
          const wanted = Array.isArray(right) ? (right as string[]) : [];
          return wanted.some((t) => memoTagList.includes(t));
        }
        if (Array.isArray(right)) {
          return right.includes(left);
        }
        return false;
      }

      const left = evaluate(expr.left, memo, env);
      const right = evaluate(expr.right, memo, env);

      if (expr.op === "+") return Number(left) + Number(right);
      if (expr.op === "-") return Number(left) - Number(right);
      if (expr.op === "==") {
        if (Array.isArray(left) && typeof right === "string") return left.includes(right);
        return left === right;
      }
      if (expr.op === "!=") {
        if (Array.isArray(left) && typeof right === "string") return !left.includes(right);
        return left !== right;
      }
      if (expr.op === "<") return Number(left) < Number(right);
      if (expr.op === "<=") return Number(left) <= Number(right);
      if (expr.op === ">") return Number(left) > Number(right);
      if (expr.op === ">=") return Number(left) >= Number(right);
      return false;
    }
    case "call": {
      // Global functions
      if (!expr.target) {
        if (expr.callee === "now" && expr.args.length === 0) {
          return Math.floor(Date.now() / 1000);
        }
        if (expr.callee === "timestamp" && expr.args.length === 1) {
          return parseTimestampValue(evaluate(expr.args[0], memo, env));
        }
        if (expr.callee === "size" && expr.args.length === 1) {
          const arg = evaluate(expr.args[0], memo, env);
          if (typeof arg === "string" || Array.isArray(arg)) return arg.length;
          return 0;
        }
        if (expr.callee === "int" && expr.args.length === 1) {
          return Math.trunc(Number(evaluate(expr.args[0], memo, env)));
        }
        return false;
      }

      // List comprehensions: tags.exists(t, pred) / tags.all(t, pred)
      if ((expr.callee === "exists" || expr.callee === "all") && expr.args.length === 2 && expr.args[0].type === "ident") {
        const list = evaluate(expr.target, memo, env);
        if (!Array.isArray(list)) return false;
        const varName = expr.args[0].name;
        const pred = expr.args[1];
        if (expr.callee === "exists") {
          return list.some((item) => Boolean(evaluate(pred, memo, { ...env, [varName]: item })));
        }
        return list.length > 0 && list.every((item) => Boolean(evaluate(pred, memo, { ...env, [varName]: item })));
      }

      const targetVal = evaluate(expr.target, memo, env);
      const arg0 = expr.args.length > 0 ? evaluate(expr.args[0], memo, env) : undefined;
      if (typeof targetVal === "string" && typeof arg0 === "string") {
        if (expr.callee === "contains") {
          // Match backend case-insensitive content.contains + markdown escape stripping.
          if (expr.target.type === "ident" && expr.target.name === "content") {
            const needle = arg0.toLowerCase();
            return targetVal.toLowerCase().includes(needle) || stripMarkdownEscapes(targetVal).toLowerCase().includes(needle);
          }
          return targetVal.includes(arg0);
        }
        if (expr.callee === "startsWith") return targetVal.startsWith(arg0);
        if (expr.callee === "endsWith") return targetVal.endsWith(arg0);
      }
      return false;
    }
  }
}

function collectAndConjuncts(expr: Expr, out: Expr[]): void {
  if (expr.type === "binary" && expr.op === "&&") {
    collectAndConjuncts(expr.left, out);
    collectAndConjuncts(expr.right, out);
  } else {
    out.push(expr);
  }
}

function creatorEqualityTarget(expr: Expr): string | undefined {
  if (expr.type !== "binary" || expr.op !== "==") return undefined;
  if (expr.left.type === "ident" && expr.left.name === "creator" && expr.right.type === "literal" && typeof expr.right.value === "string") {
    return expr.right.value;
  }
  if (expr.right.type === "ident" && expr.right.name === "creator" && expr.left.type === "literal" && typeof expr.left.value === "string") {
    return expr.left.value;
  }
  return undefined;
}

/**
 * Returns true when a memo query or stats query is guaranteed to be scoped strictly
 * to `userName`'s own memos (so the user's personal local replica is a complete source).
 */
export function isPersonalQueryFilter(filter: string | undefined, userName: string | undefined, state?: State): boolean {
  if (!userName) return false;
  const trimmed = filter?.trim() ?? "";
  if (!trimmed) {
    // Archived views without a creator clause only show the signed-in user's own archived memos.
    return state === State.ARCHIVED;
  }
  const ast = compileCELFilter(trimmed);
  if (!ast) return false;
  const conjuncts: Expr[] = [];
  collectAndConjuncts(ast, conjuncts);
  const creators = conjuncts.map(creatorEqualityTarget).filter((c): c is string => Boolean(c));
  if (creators.length > 0) {
    return creators.every((c) => c === userName);
  }
  return state === State.ARCHIVED;
}

/** Returns true when `filter` can be evaluated locally in the browser. */
export function canEvaluateCELFilter(filter: string | undefined): boolean {
  const trimmed = filter?.trim() ?? "";
  if (!trimmed) return true;
  return compileCELFilter(trimmed) !== undefined;
}

/** Tests whether `memo` satisfies a Memos CEL filter string. Empty filter matches every memo. */
export function matchesCELFilter(memo: Memo, filter: string | undefined): boolean {
  const trimmed = filter?.trim() ?? "";
  if (!trimmed) return true;
  const ast = compileCELFilter(trimmed);
  if (!ast) return false;
  return Boolean(evaluate(ast, memo, {}));
}

export interface LocalMemoQueryOptions {
  state?: State;
  filter?: string;
  orderBy?: string;
}

/** Filters and sorts a collection of local memos matching `ListMemosRequest` semantics. */
export function queryLocalMemos(memos: Memo[], options: LocalMemoQueryOptions = {}): Memo[] {
  const targetState = options.state ?? State.NORMAL;
  const filtered = memos.filter((memo) => {
    if ((memo.state ?? State.NORMAL) !== targetState) return false;
    return matchesCELFilter(memo, options.filter);
  });

  const orderBy = (options.orderBy || "create_time desc").toLowerCase();
  const pinnedFirst = orderBy.includes("pinned");
  const byUpdated = orderBy.includes("update_time");
  const asc = orderBy.includes(" asc");

  return filtered.sort((a, b) => {
    if (pinnedFirst && a.pinned !== b.pinned) {
      return a.pinned ? -1 : 1;
    }
    const aTime = byUpdated ? memoTimestampSeconds(a.updateTime ?? a.createTime) : memoTimestampSeconds(a.createTime);
    const bTime = byUpdated ? memoTimestampSeconds(b.updateTime ?? b.createTime) : memoTimestampSeconds(b.createTime);
    if (aTime !== bTime) {
      return asc ? aTime - bTime : bTime - aTime;
    }
    return b.name.localeCompare(a.name);
  });
}

/**
 * Computes UserStats (tag counts, calendar timestamps, property counts, total count)
 * locally from the user's replicated memos, matching `GetUserStats` / `ListUserStats` semantics.
 */
export function computeLocalUserStats(userName: string, memos: Memo[], filter?: string, state: State = State.NORMAL): UserStats {
  const matching = queryLocalMemos(memos, { state, filter });
  const tagCounts: Record<string, number> = {};
  const pinnedMemos: string[] = [];
  const memoCreatedTimestamps = [];
  const memoUpdatedTimestamps = [];
  let linkCount = 0;
  let codeCount = 0;
  let todoCount = 0;
  let undoCount = 0;

  for (const memo of matching) {
    for (const tag of memoTags(memo)) {
      tagCounts[tag] = (tagCounts[tag] ?? 0) + 1;
    }
    if (memo.pinned) {
      pinnedMemos.push(memo.name);
    }
    const created = memo.createTime ?? timestampFromDate(new Date(0));
    const updated = memo.updateTime ?? created;
    memoCreatedTimestamps.push(created);
    memoUpdatedTimestamps.push(updated);
    if (hasLink(memo)) linkCount++;
    if (hasCode(memo)) codeCount++;
    if (hasTaskList(memo)) todoCount++;
    if (hasIncompleteTasks(memo)) undoCount++;
  }

  return create(UserStatsSchema, {
    name: `${userName}/stats`,
    memoCreatedTimestamps,
    memoUpdatedTimestamps,
    memoTypeStats: create(UserStats_MemoTypeStatsSchema, {
      linkCount,
      codeCount,
      todoCount,
      undoCount,
    }),
    tagCounts,
    pinnedMemos,
    totalMemoCount: matching.length,
  });
}
