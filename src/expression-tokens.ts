import { requireDefined } from './errors.js';

export interface Token {
  readonly kind: 'word' | 'number' | 'string' | 'name' | 'symbol';
  readonly text: string;
}

function stringLiteral(sql: string, start: number): { value: string; end: number } {
  let cursor = start + 1;
  let value = '';
  while (cursor < sql.length) {
    const character = sql[cursor];
    if (character === "'") {
      if (sql[cursor + 1] === "'") {value += "'"; cursor += 2; continue;}
      return { value, end: cursor + 1 };
    }
    if (character !== '\\') {value += character; cursor++; continue;}

    const escaped = sql[cursor + 1];
    if (escaped === undefined) {break;}
    cursor += 2;
    if (escaped === 'u' || escaped === 'U') {
      const width = escaped === 'u' ? 4 : 8;
      const digits = sql.slice(cursor, cursor + width);
      if (digits.length !== width || !/^[0-9a-f]+$/i.test(digits)) {
        throw new SyntaxError(`Unsupported SQL string escape at offset ${cursor - 2}`);
      }
      const codePoint = Number.parseInt(digits, 16);
      if (escaped === 'U' && codePoint > 0x10ffff) {
        throw new SyntaxError(`Unsupported SQL string escape at offset ${cursor - 2}`);
      }
      value += escaped === 'u' ? String.fromCharCode(codePoint) : String.fromCodePoint(codePoint);
      cursor += width;
      continue;
    }
    if (escaped >= '0' && escaped <= '7') {
      const width = escaped <= '3' ? 3 : 2;
      let digits = escaped;
      while (digits.length < width && /^[0-7]$/.test(sql[cursor] ?? '')) {
        digits += sql[cursor];
        cursor++;
      }
      const codePoint = Number.parseInt(digits, 8);
      if (codePoint > 0xff) {throw new SyntaxError(`Unsupported SQL string escape at offset ${cursor - digits.length - 1}`);}
      value += String.fromCharCode(codePoint);
      continue;
    }
    const replacements: Readonly<Record<string, string>> = {
      '0': '\0', b: '\b', n: '\n', r: '\r', t: '\t', Z: '\u001a',
    };
    if (escaped === '%' || escaped === '_') {value += `\\${escaped}`;}
    else {value += replacements[escaped] ?? escaped;}
  }
  throw new SyntaxError(`Unsupported SQL syntax at offset ${start}`);
}

export function tokens(sql: string): Token[] {
  const result: Token[] = [];
  const pattern = /\s*(?:(\d+(?:\.\d*)?(?:[eE][+-]?\d+)?(?:[lLfFdD]|[bB][dD])?|\.\d+)|([A-Za-z_][A-Za-z_\d]*)|('[^'\\]*')|(`(?:[^`]|\x60\x60)*`)|(<=>|<>|<=|>=|!=|==|[<>=(),.+*%-]))/gy;
  for (let end = 0; end < sql.length;) {
    const leading = /^\s*/.exec(sql.slice(end))?.[0] ?? '';
    const start = end + leading.length;
    if (sql[start] === "'") {
      const parsed = stringLiteral(sql, start);
      result.push({ kind: 'string', text: parsed.value });
      end = parsed.end;
      continue;
    }
    pattern.lastIndex = end;
    const match = pattern.exec(sql);
    if (!match) {
      if (sql.slice(end).trim() === '') {break;}
      throw new SyntaxError(`Unsupported SQL syntax at offset ${end}`);
    }
    end = pattern.lastIndex;
    if (match[1] !== undefined) {result.push({ kind: 'number', text: match[1] });}
    else if (match[2] !== undefined) {result.push({ kind: 'word', text: match[2] });}
    else if (match[3] !== undefined) {result.push({ kind: 'string', text: match[3].slice(1, -1) });}
    else if (match[4] !== undefined) {result.push({ kind: 'name', text: match[4].slice(1, -1).replace(/``/g, '`') });}
    else {
      if (match[5] === '-' && sql[end] === '-') {throw new SyntaxError('Unsupported SQL comment');}
      result.push({ kind: 'symbol', text: requireDefined(match[5]) });
    }
  }
  return result;
}

