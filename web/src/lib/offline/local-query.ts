import { create } from "@bufbuild/protobuf";
import { timestampFromDate } from "@bufbuild/protobuf/wkt";
import { extractMemoTags } from "@/lib/memo-ast";
import { getVisibilityName } from "@/lib/resource-names";
import { State } from "@/types/proto/api/common_pb";
import { type Memo, Memo_PropertySchema } from "@/types/proto/api/memo_service_pb";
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

const MAX_FILTER_LENGTH = 4096;
const MAX_TOKENS = 512;
const MAX_AST_DEPTH = 64;
const MAX_PARSED_FILTER_CACHE_SIZE = 200;

const KNOWN_FIELDS = new Set([
  "content",
  "name",
  "creator",
  "created_ts",
  "create_time",
  "display_time",
  "updated_ts",
  "update_time",
  "pinned",
  "visibility",
  "space",
  "parent",
  "tags",
  "tag",
  "has_task_list",
  "has_incomplete_tasks",
  "has_link",
  "has_code",
  "has_location",
  "has_attachments",
  "has_image",
  "now",
]);

const GLOBAL_FUNCTION_ARITY: Record<string, number> = {
  now: 0,
  timestamp: 1,
  duration: 1,
  size: 1,
  int: 1,
};

const SETS_METHOD_ARITY: Record<string, number> = {
  contains: 2,
  intersects: 2,
  equivalent: 2,
};

const TARGET_METHOD_ARITY: Record<string, number> = {
  contains: 1,
  startsWith: 1,
  endsWith: 1,
  size: 0,
  getFullYear: 0,
  getMonth: 0,
  getDate: 0,
  getDayOfWeek: 0,
  getHours: 0,
  getMinutes: 0,
  getSeconds: 0,
};

function readStringLiteral(input: string, startIndex: number, raw: boolean): { value: string; nextIndex: number } {
  const quote = input[startIndex];
  const n = input.length;
  let i = startIndex + 1;
  let str = "";
  while (i < n && input[i] !== quote) {
    if (!raw && input[i] === "\\" && i + 1 < n) {
      i++;
      const esc = input[i];
      if (esc === "n") str += "\n";
      else if (esc === "r") str += "\r";
      else if (esc === "t") str += "\t";
      else if (esc === "u" && i + 4 < n) {
        const hex = input.slice(i + 1, i + 5);
        if (/^[0-9a-fA-F]{4}$/.test(hex)) {
          str += String.fromCharCode(Number.parseInt(hex, 16));
          i += 4;
        } else {
          str += esc;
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
  return { value: str, nextIndex: i + 1 };
}

const SINGLE_CHAR_TOKENS: Record<string, TokenKind> = {
  "(": "lparen",
  ")": "rparen",
  "[": "lbracket",
  "]": "rbracket",
  ",": "comma",
  ".": "dot",
};

function tokenize(input: string): Token[] {
  if (input.length > MAX_FILTER_LENGTH) {
    throw new Error("CEL filter exceeds maximum length");
  }
  const tokens: Token[] = [];
  let i = 0;
  const n = input.length;

  const pushToken = (kind: TokenKind, value: string) => {
    if (tokens.length >= MAX_TOKENS) {
      throw new Error("CEL filter exceeds maximum token count");
    }
    tokens.push({ kind, value });
  };

  while (i < n) {
    const ch = input[i];
    if (/\s/.test(ch)) {
      i++;
      continue;
    }

    // Two-character operators
    const two = input.slice(i, i + 2);
    if (two === "&&" || two === "||" || two === "==" || two === "!=" || two === "<=" || two === ">=") {
      pushToken("op", two);
      i += 2;
      continue;
    }

    // Single-character punctuation / operators
    const singleCharKind = SINGLE_CHAR_TOKENS[ch];
    if (singleCharKind) {
      pushToken(singleCharKind, ch);
      i++;
      continue;
    }
    if (ch === "!" || ch === "<" || ch === ">" || ch === "+" || ch === "-") {
      pushToken("op", ch);
      i++;
      continue;
    }

    // Raw string literals (r"..." or r'...')
    if ((ch === "r" || ch === "R") && i + 1 < n && (input[i + 1] === '"' || input[i + 1] === "'")) {
      const parsed = readStringLiteral(input, i + 1, true);
      pushToken("string", parsed.value);
      i = parsed.nextIndex;
      continue;
    }

    // String literals ("..." or '...')
    if (ch === '"' || ch === "'") {
      const parsed = readStringLiteral(input, i, false);
      pushToken("string", parsed.value);
      i = parsed.nextIndex;
      continue;
    }

    // Numbers
    if (/[0-9]/.test(ch)) {
      const start = i;
      while (i < n && /[0-9.]/.test(input[i])) i++;
      const rawNum = input.slice(start, i);
      if (!/^\d+(\.\d+)?$/.test(rawNum)) {
        throw new Error(`Invalid number literal in CEL filter: ${rawNum}`);
      }
      pushToken("number", rawNum);
      continue;
    }

    // Identifiers and keywords
    if (/[a-zA-Z_]/.test(ch)) {
      const start = i;
      while (i < n && /[a-zA-Z0-9_]/.test(input[i])) i++;
      const word = input.slice(start, i);
      if (word === "true" || word === "false") {
        pushToken("boolean", word);
      } else if (word === "null") {
        pushToken("null", word);
      } else if (word === "in") {
        pushToken("op", "in");
      } else {
        pushToken("ident", word);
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
  private depth = 0;
  constructor(private readonly tokens: Token[]) {}

  private enterDepth() {
    this.depth++;
    if (this.depth > MAX_AST_DEPTH) {
      throw new Error("CEL filter exceeds maximum nesting depth");
    }
  }

  private leaveDepth() {
    this.depth--;
  }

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
    this.enterDepth();
    try {
      let left = this.parseAnd();
      while (this.match("op", "||")) {
        left = { type: "binary", op: "||", left, right: this.parseAnd() };
      }
      return left;
    } finally {
      this.leaveDepth();
    }
  }

  private parseAnd(): Expr {
    this.enterDepth();
    try {
      let left = this.parseRelation();
      while (this.match("op", "&&")) {
        left = { type: "binary", op: "&&", left, right: this.parseRelation() };
      }
      return left;
    } finally {
      this.leaveDepth();
    }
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
    this.enterDepth();
    try {
      if (this.match("op", "!")) {
        return { type: "unary", op: "!", operand: this.parseUnary() };
      }
      if (this.match("op", "-")) {
        return { type: "unary", op: "-", operand: this.parseUnary() };
      }
      return this.parsePostfix();
    } finally {
      this.leaveDepth();
    }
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

/** Validates that every identifier, function, and method in the AST is supported locally. */
function validateExpr(expr: Expr, boundVars: ReadonlySet<string>, depth = 0): void {
  if (depth > MAX_AST_DEPTH) {
    throw new Error("CEL filter AST exceeds maximum depth");
  }
  switch (expr.type) {
    case "literal":
      return;
    case "ident":
      if (!KNOWN_FIELDS.has(expr.name) && !boundVars.has(expr.name)) {
        throw new Error(`Unsupported CEL identifier: ${expr.name}`);
      }
      return;
    case "list":
      for (const item of expr.items) validateExpr(item, boundVars, depth + 1);
      return;
    case "unary":
      validateExpr(expr.operand, boundVars, depth + 1);
      return;
    case "binary":
      validateExpr(expr.left, boundVars, depth + 1);
      validateExpr(expr.right, boundVars, depth + 1);
      return;
    case "call": {
      if (!expr.target) {
        const arity = Object.hasOwn(GLOBAL_FUNCTION_ARITY, expr.callee) ? GLOBAL_FUNCTION_ARITY[expr.callee] : undefined;
        if (arity === undefined || expr.args.length !== arity) {
          throw new Error(`Unsupported CEL function: ${expr.callee}`);
        }
        for (const arg of expr.args) validateExpr(arg, boundVars, depth + 1);
        return;
      }
      if (expr.target.type === "ident" && expr.target.name === "sets") {
        const arity = Object.hasOwn(SETS_METHOD_ARITY, expr.callee) ? SETS_METHOD_ARITY[expr.callee] : undefined;
        if (arity === undefined || expr.args.length !== arity) {
          throw new Error(`Unsupported CEL sets method: sets.${expr.callee}`);
        }
        for (const arg of expr.args) validateExpr(arg, boundVars, depth + 1);
        return;
      }
      if (expr.callee === "exists" || expr.callee === "all") {
        if (expr.args.length !== 2 || expr.args[0].type !== "ident") {
          throw new Error(`Invalid CEL comprehension: ${expr.callee}`);
        }
        validateExpr(expr.target, boundVars, depth + 1);
        const nextVars = new Set(boundVars);
        nextVars.add(expr.args[0].name);
        validateExpr(expr.args[1], nextVars, depth + 1);
        return;
      }
      const arity = Object.hasOwn(TARGET_METHOD_ARITY, expr.callee) ? TARGET_METHOD_ARITY[expr.callee] : undefined;
      if (arity === undefined || expr.args.length !== arity) {
        throw new Error(`Unsupported CEL method: ${expr.callee}`);
      }
      validateExpr(expr.target, boundVars, depth + 1);
      for (const arg of expr.args) validateExpr(arg, boundVars, depth + 1);
    }
  }
}

const parsedCache = new Map<string, Expr | null>();

/** Parses and validates a CEL filter string, caching compiled ASTs. Returns undefined if unsupported or invalid. */
function compileCELFilter(filter: string | undefined): Expr | undefined {
  const trimmed = filter?.trim() ?? "";
  if (!trimmed) return undefined;
  const cached = parsedCache.get(trimmed);
  if (cached !== undefined) return cached ?? undefined;
  try {
    const ast = new Parser(tokenize(trimmed)).parse();
    validateExpr(ast, new Set());
    if (parsedCache.size >= MAX_PARSED_FILTER_CACHE_SIZE) parsedCache.clear();
    parsedCache.set(trimmed, ast);
    return ast;
  } catch {
    if (parsedCache.size >= MAX_PARSED_FILTER_CACHE_SIZE) parsedCache.clear();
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

function hasMarkdownBracketLink(content: string, requireBang: boolean): boolean {
  let i = 0;
  while (i < content.length) {
    const openBracket = content.indexOf("[", i);
    if (openBracket === -1) return false;
    const closeBracket = content.indexOf("]", openBracket + 1);
    if (closeBracket === -1) return false;
    const effectiveOpen = content.lastIndexOf("[", closeBracket - 1);
    const isImage = effectiveOpen > 0 && content[effectiveOpen - 1] === "!";
    const hasLabel = closeBracket > effectiveOpen + 1;
    if (content[closeBracket + 1] === "(" && (requireBang ? isImage : hasLabel)) {
      const closeParen = content.indexOf(")", closeBracket + 2);
      if (closeParen === -1) return false;
      if (closeParen > closeBracket + 2) return true;
    }
    i = closeBracket + 1;
  }
  return false;
}

function hasInlineImage(content: string): boolean {
  return hasMarkdownBracketLink(content, true);
}

function hasMarkdownTaskList(content: string): boolean {
  return /^[ \t]*[-*+][ \t]+\[[ xX]\]/m.test(content);
}

function hasMarkdownIncompleteTasks(content: string): boolean {
  return /^[ \t]*[-*+][ \t]+\[ \]/m.test(content);
}

function hasMarkdownLink(content: string): boolean {
  return /https?:\/\//.test(content) || hasMarkdownBracketLink(content, false);
}

function hasMarkdownCode(content: string): boolean {
  return /`[^`]+`/.test(content);
}

/** Derives `Memo.property` flags from markdown content using linear-time checks. */
export function deriveMemoProperty(content: string, existing?: Memo["property"]): Memo["property"] {
  return create(Memo_PropertySchema, {
    title: existing?.title ?? "",
    hasLink: hasMarkdownLink(content),
    hasTaskList: hasMarkdownTaskList(content),
    hasCode: hasMarkdownCode(content),
    hasIncompleteTasks: hasMarkdownIncompleteTasks(content),
    hasInlineImage: hasInlineImage(content),
  });
}

function hasTaskList(memo: Memo): boolean {
  if (memo.property?.hasTaskList !== undefined) return memo.property.hasTaskList;
  return hasMarkdownTaskList(memo.content);
}

function hasIncompleteTasks(memo: Memo): boolean {
  if (memo.property?.hasIncompleteTasks !== undefined) return memo.property.hasIncompleteTasks;
  return hasMarkdownIncompleteTasks(memo.content);
}

function hasLink(memo: Memo): boolean {
  if (memo.property?.hasLink !== undefined) return memo.property.hasLink;
  return hasMarkdownLink(memo.content);
}

function hasCode(memo: Memo): boolean {
  if (memo.property?.hasCode !== undefined) return memo.property.hasCode;
  return hasMarkdownCode(memo.content);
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
  if (Object.hasOwn(env, name)) return env[name];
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

/** Parses Go/CEL duration strings such as `"24h"`, `"1h30m"`, `"-7d"`, `"500ms"` into seconds. */
function parseDurationSeconds(value: unknown): number {
  if (typeof value === "number") return value;
  if (typeof value !== "string") return 0;
  const trimmed = value.trim();
  const sign = trimmed.startsWith("-") ? -1 : 1;
  const body = trimmed.replace(/^[+-]/, "");
  if (!body) return 0;
  const partPattern = /(\d+(?:\.\d+)?)(ns|us|µs|ms|s|m|h|d)/gy;
  let total = 0;
  let consumed = 0;
  while (consumed < body.length) {
    partPattern.lastIndex = consumed;
    const match = partPattern.exec(body);
    if (!match) return 0;
    consumed = partPattern.lastIndex;
    const amount = Number(match[1]);
    switch (match[2]) {
      case "ns":
        total += amount / 1e9;
        break;
      case "us":
      case "µs":
        total += amount / 1e6;
        break;
      case "ms":
        total += amount / 1e3;
        break;
      case "s":
        total += amount;
        break;
      case "m":
        total += amount * 60;
        break;
      case "h":
        total += amount * 3600;
        break;
      case "d":
        total += amount * 86400;
        break;
    }
  }
  return sign * total;
}

const MAX_EVAL_STEPS = 10_000;

interface EvalBudget {
  steps: number;
}

function evaluateBinary(expr: Extract<Expr, { type: "binary" }>, memo: Memo, env: Record<string, unknown>, budget: EvalBudget): unknown {
  if (expr.op === "&&") return Boolean(evaluate(expr.left, memo, env, budget)) && Boolean(evaluate(expr.right, memo, env, budget));
  if (expr.op === "||") return Boolean(evaluate(expr.left, memo, env, budget)) || Boolean(evaluate(expr.right, memo, env, budget));

  // `tag in ["a", "b"]` checks whether the memo has any listed tag.
  if (expr.op === "in") {
    const left = evaluate(expr.left, memo, env, budget);
    const right = evaluate(expr.right, memo, env, budget);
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

  const left = evaluate(expr.left, memo, env, budget);
  const right = evaluate(expr.right, memo, env, budget);

  if (expr.op === "+") return Number(left) + Number(right);
  if (expr.op === "-") return Number(left) - Number(right);
  if (expr.op === "==") {
    if (Array.isArray(left) && typeof right === "string") return left.includes(right);
    if (typeof left === "string" && Array.isArray(right)) return right.includes(left);
    return left === right;
  }
  if (expr.op === "!=") {
    if (Array.isArray(left) && typeof right === "string") return !left.includes(right);
    if (typeof left === "string" && Array.isArray(right)) return !right.includes(left);
    return left !== right;
  }
  if (expr.op === "<") return Number(left) < Number(right);
  if (expr.op === "<=") return Number(left) <= Number(right);
  if (expr.op === ">") return Number(left) > Number(right);
  if (expr.op === ">=") return Number(left) >= Number(right);
  return false;
}

function evaluateCall(expr: Extract<Expr, { type: "call" }>, memo: Memo, env: Record<string, unknown>, budget: EvalBudget): unknown {
  // Global functions
  if (!expr.target) {
    if (expr.callee === "now" && expr.args.length === 0) {
      return Math.floor(Date.now() / 1000);
    }
    if (expr.callee === "timestamp" && expr.args.length === 1) {
      return parseTimestampValue(evaluate(expr.args[0], memo, env, budget));
    }
    if (expr.callee === "duration" && expr.args.length === 1) {
      return parseDurationSeconds(evaluate(expr.args[0], memo, env, budget));
    }
    if (expr.callee === "size" && expr.args.length === 1) {
      const arg = evaluate(expr.args[0], memo, env, budget);
      if (typeof arg === "string" || Array.isArray(arg)) return arg.length;
      return 0;
    }
    if (expr.callee === "int" && expr.args.length === 1) {
      return Math.trunc(Number(evaluate(expr.args[0], memo, env, budget)));
    }
    return false;
  }

  // sets.* library functions
  if (expr.target.type === "ident" && expr.target.name === "sets" && expr.args.length === 2) {
    const first = evaluate(expr.args[0], memo, env, budget);
    const second = evaluate(expr.args[1], memo, env, budget);
    if (!Array.isArray(first) || !Array.isArray(second)) return false;
    const setA = new Set(first);
    const setB = new Set(second);
    if (expr.callee === "contains") return [...setB].every((item) => setA.has(item));
    if (expr.callee === "intersects") return [...setA].some((item) => setB.has(item));
    if (expr.callee === "equivalent") return setA.size === setB.size && [...setA].every((item) => setB.has(item));
    return false;
  }

  // List comprehensions: tags.exists(t, pred) / tags.all(t, pred)
  if ((expr.callee === "exists" || expr.callee === "all") && expr.args.length === 2 && expr.args[0].type === "ident") {
    const list = evaluate(expr.target, memo, env, budget);
    if (!Array.isArray(list)) return false;
    const varName = expr.args[0].name;
    const pred = expr.args[1];
    const withVar = (item: unknown): Record<string, unknown> => {
      const child = Object.assign(Object.create(null) as Record<string, unknown>, env);
      child[varName] = item;
      return child;
    };
    if (expr.callee === "exists") {
      return list.some((item) => Boolean(evaluate(pred, memo, withVar(item), budget)));
    }
    // Matches backend filter/render.go ComprehensionAll (`length > 0 AND NOT EXISTS ...`).
    return list.length > 0 && list.every((item) => Boolean(evaluate(pred, memo, withVar(item), budget)));
  }

  const targetVal = evaluate(expr.target, memo, env, budget);
  if (expr.callee === "size" && expr.args.length === 0) {
    if (typeof targetVal === "string" || Array.isArray(targetVal)) return targetVal.length;
    return 0;
  }

  if (typeof targetVal === "number" && expr.args.length === 0) {
    const date = new Date(targetVal * 1000);
    switch (expr.callee) {
      case "getFullYear":
        return date.getUTCFullYear();
      case "getMonth":
        return date.getUTCMonth();
      case "getDate":
        return date.getUTCDate();
      case "getDayOfWeek":
        return date.getUTCDay();
      case "getHours":
        return date.getUTCHours();
      case "getMinutes":
        return date.getUTCMinutes();
      case "getSeconds":
        return date.getUTCSeconds();
    }
  }

  const arg0 = expr.args.length > 0 ? evaluate(expr.args[0], memo, env, budget) : undefined;
  if (typeof targetVal === "string" && typeof arg0 === "string") {
    const isContent = expr.target.type === "ident" && expr.target.name === "content";
    if (expr.callee === "contains") {
      // Match backend case-insensitive content.contains + markdown escape stripping.
      if (isContent) {
        const needle = arg0.toLowerCase();
        return targetVal.toLowerCase().includes(needle) || stripMarkdownEscapes(targetVal).toLowerCase().includes(needle);
      }
      return targetVal.includes(arg0);
    }
    if (expr.callee === "startsWith") {
      return isContent ? targetVal.toLowerCase().startsWith(arg0.toLowerCase()) : targetVal.startsWith(arg0);
    }
    if (expr.callee === "endsWith") {
      if (isContent) {
        return trimTrailingLineBreaks(targetVal).toLowerCase().endsWith(trimTrailingLineBreaks(arg0).toLowerCase());
      }
      return targetVal.endsWith(arg0);
    }
  }
  return false;
}

function trimTrailingLineBreaks(value: string): string {
  let end = value.length;
  while (end > 0) {
    const code = value.charCodeAt(end - 1);
    if (code !== 10 && code !== 13) break;
    end--;
  }
  return end === value.length ? value : value.slice(0, end);
}

function evaluate(expr: Expr, memo: Memo, env: Record<string, unknown>, budget: EvalBudget): unknown {
  if (++budget.steps > MAX_EVAL_STEPS) {
    throw new Error("CEL filter evaluation exceeded step budget");
  }
  switch (expr.type) {
    case "literal":
      return expr.value;
    case "ident":
      return resolveField(memo, expr.name, env);
    case "list":
      return expr.items.map((item) => evaluate(item, memo, env, budget));
    case "unary": {
      const val = evaluate(expr.operand, memo, env, budget);
      if (expr.op === "!") return !val;
      if (expr.op === "-") return -Number(val);
      return val;
    }
    case "binary":
      return evaluateBinary(expr, memo, env, budget);
    case "call":
      return evaluateCall(expr, memo, env, budget);
  }
}

function collectAndConjuncts(root: Expr): Expr[] {
  const out: Expr[] = [];
  const stack: Expr[] = [root];
  while (stack.length > 0) {
    const expr = stack.pop();
    if (!expr) continue;
    if (expr.type === "binary" && expr.op === "&&") {
      stack.push(expr.right, expr.left);
    } else {
      out.push(expr);
    }
  }
  return out;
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
  const conjuncts = collectAndConjuncts(ast);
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
  try {
    return Boolean(evaluate(ast, memo, Object.create(null) as Record<string, unknown>, { steps: 0 }));
  } catch {
    return false;
  }
}

export interface LocalMemoQueryOptions {
  state?: State;
  filter?: string;
  orderBy?: string;
}

interface OrderClause {
  field: "pinned" | "create_time" | "update_time" | "name";
  asc: boolean;
}

function parseOrderBy(orderBy: string | undefined): OrderClause[] {
  const raw = (orderBy || "create_time desc").trim();
  const clauses: OrderClause[] = [];
  for (const part of raw.split(",")) {
    const tokens = part.trim().toLowerCase().split(/\s+/).filter(Boolean);
    if (tokens.length === 0) continue;
    const fieldName = tokens[0];
    const dir = tokens[1];
    if (fieldName === "pinned") {
      // Backend always orders pinned memos first (DESC) regardless of direction keyword.
      clauses.push({ field: "pinned", asc: false });
    } else if (fieldName === "update_time" || fieldName === "updated_ts") {
      clauses.push({ field: "update_time", asc: dir === "asc" });
    } else if (fieldName === "create_time" || fieldName === "created_ts" || fieldName === "display_time") {
      clauses.push({ field: "create_time", asc: dir === "asc" });
    } else if (fieldName === "name") {
      clauses.push({ field: "name", asc: dir === "asc" });
    }
  }
  if (clauses.length === 0) {
    return [{ field: "create_time", asc: false }];
  }
  if (clauses.length === 1 && clauses[0].field === "pinned") {
    clauses.push({ field: "create_time", asc: false });
  }
  return clauses;
}

function compareByClause(a: Memo, b: Memo, clause: OrderClause): number {
  let diff = 0;
  switch (clause.field) {
    case "pinned":
      diff = Number(Boolean(a.pinned)) - Number(Boolean(b.pinned));
      break;
    case "update_time":
      diff = memoTimestampSeconds(a.updateTime ?? a.createTime) - memoTimestampSeconds(b.updateTime ?? b.createTime);
      break;
    case "create_time":
      diff = memoTimestampSeconds(a.createTime) - memoTimestampSeconds(b.createTime);
      break;
    case "name":
      diff = a.name.localeCompare(b.name);
      break;
  }
  return clause.asc ? diff : -diff;
}

/** Filters and sorts a collection of local memos matching `ListMemosRequest` semantics. */
export function queryLocalMemos(memos: Memo[], options: LocalMemoQueryOptions = {}): Memo[] {
  const targetState = options.state || State.NORMAL;
  const filtered = memos.filter((memo) => {
    if ((memo.state || State.NORMAL) !== targetState) return false;
    return matchesCELFilter(memo, options.filter);
  });

  const clauses = parseOrderBy(options.orderBy);
  return filtered.sort((a, b) => {
    for (const clause of clauses) {
      const diff = compareByClause(a, b, clause);
      if (diff !== 0) return diff;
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
  const tagCounts: Record<string, number> = Object.create(null);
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
