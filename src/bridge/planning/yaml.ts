export class PlanImportError extends Error {
  constructor(public readonly code: string, message: string, public readonly line?: number, public readonly column?: number, public readonly field?: string) {
    super(message);
    this.name = 'PlanImportError';
  }
}

/** Deliberately small YAML subset; unsupported syntax is rejected, never expanded. */
export function parsePlanYaml(text: string): unknown {
  if (Buffer.byteLength(text, 'utf8') > 256 * 1024) throw new PlanImportError('SIZE_LIMIT', 'Plan exceeds 256 KiB');
  const lines = text.replace(/\r\n/g, '\n').split('\n');
  const fail = (line: number, message: string, column = 1): never => { throw new PlanImportError('YAML_SYNTAX', message, line + 1, column); };
  function clean(s: string, n: number, column = 1): string {
    let quote = ''; let quoteStart = 0;
    for (let i = 0; i < s.length; i++) {
      const c = s[i];
      if (quote === '"' && c === '\\') { i++; continue; }
      if (quote === "'" && c === "'" && s[i + 1] === "'") { i++; continue; }
      if (quote && c === quote) quote = '';
      else if (!quote && (c === '"' || c === "'") && (!s.slice(0, i).trim() || (s.trimStart().startsWith('[') && /[\[,]/.test(s.slice(0, i).trimEnd().slice(-1))))) { quote = c; quoteStart = i; }
      else if (!quote && c === '#' && (i === 0 || /\s/.test(s[i - 1]))) return s.slice(0, i).trimEnd();
    }
    if (quote) fail(n, 'Unterminated quoted string', column + quoteStart);
    return s.trimEnd();
  }
  function scalar(raw: string, n: number, column: number, allowFlow = true): unknown {
    const leading = raw.length - raw.trimStart().length; column += leading;
    const s = clean(raw.trim(), n, column);
    if (!s || s === 'null' || s === '~') return null;
    if (s.startsWith('"')) { try { return JSON.parse(s); } catch { return fail(n, 'Invalid double-quoted string', column); } }
    if (s.startsWith("'")) { if (!/^'(?:[^']|'')*'$/.test(s)) return fail(n, 'Invalid quoted string', column); return s.slice(1, -1).replace(/''/g, "'"); }
    if (s.startsWith('[')) {
      if (!allowFlow) return fail(n, 'Nested flow sequences are unsupported', column);
      if (!s.endsWith(']')) return fail(n, 'Invalid flow sequence', column);
      const inner = s.slice(1, -1); const parts: Array<{ value: string; offset: number }> = []; let start = 0; let quote = '';
      for (let i = 0; i < inner.length; i++) { const c = inner[i]; if (quote === '"' && c === '\\') { i++; continue; } if (quote === "'" && c === "'" && inner[i + 1] === "'") { i++; continue; } if (quote && c === quote) quote = ''; else if (!quote && (c === '"' || c === "'") && !inner.slice(start, i).trim()) quote = c; else if (!quote && c === ',') { parts.push({ value: inner.slice(start, i), offset: start }); start = i + 1; } }
      if (quote) return fail(n, 'Invalid flow sequence', column);
      if (!inner.trim()) return [];
      parts.push({ value: inner.slice(start), offset: start }); if (parts.some(p => !p.value.trim())) return fail(n, 'Empty flow sequence item', column);
      return parts.map(p => scalar(p.value, n, column + 1 + p.offset, false));
    }
    const colon = /:(?=\s|$)/.exec(s); if (colon) return fail(n, 'Invalid colon in plain scalar', column + colon.index);
    if (/^[&*!{}]|(?:^|\s)[&*!][^\s]*/.test(s) || /[{}\[\]]/.test(s) || s === '<<' || /^---(?:\s|$)|^\.\.\.(?:\s|$)/.test(s)) return fail(n, 'Unsupported YAML syntax', column);
    if (s === 'true') return true; if (s === 'false') return false;
    if (/^-?(?:0|[1-9]\d*)$/.test(s)) return Number(s);
    return s;
  }
  let i = 0;
  function indent(n: number): number { const s = lines[n]; if (/^ *\t/.test(s)) fail(n, 'Tab indentation is forbidden'); return s.length - s.trimStart().length; }
  function skip(): void { while (i < lines.length && (!lines[i].trim() || /^\s*#/.test(lines[i]))) i++; }
  function blockScalar(parent: number, style: string): string {
    const start = i; let end = i; let contentIndent: number | undefined;
    while (end < lines.length) { if (lines[end].trim()) { const d = indent(end); if (d <= parent) break; if (contentIndent === undefined) contentIndent = d; else if (d < contentIndent) fail(end, 'Invalid block scalar indentation', d + 1); } end++; }
    if (contentIndent === undefined) { i = end; return ''; }
    for (let n = start; n < end && !lines[n].trim(); n++) if (lines[n].length > contentIndent) fail(n, 'Invalid leading block scalar indentation', contentIndent + 1);
    const parts = lines.slice(start, end).map(s => s.trim() ? s.slice(contentIndent) : '');
    i = end;
    // split() includes a final sentinel, not a physical blank line.
    if (end === lines.length && parts[parts.length - 1] === '' && text.endsWith('\n')) parts.pop();
    while (parts.length && parts[parts.length - 1] === '') parts.pop();
    let result = ''; let previous = -1;
    for (let p = 0; p < parts.length; p++) {
      if (!parts[p]) continue;
      if (previous < 0) result += '\n'.repeat(p);
      else { const breaks = p - previous; const more = /^\s/.test(parts[previous]) || /^\s/.test(parts[p]); result += style === '|' || more ? '\n'.repeat(breaks) : breaks === 1 ? ' ' : '\n'.repeat(breaks - 1); }
      result += parts[p]; previous = p;
    }
    const lastLine = start + previous;
    if (previous >= 0 && (lastLine < lines.length - 1 || text.endsWith('\n'))) result += '\n';
    return result;
  }
  function mappingEntry(obj: Record<string, unknown>, content: string, level: number, n: number): void {
    const match = /^([A-Za-z_][A-Za-z0-9_-]*|<<):(?:\s|$)(.*)$/.exec(content);
    if (!match || match[1] === '<<') fail(n, 'Expected a mapping key');
    const key = match![1]; if (Object.prototype.hasOwnProperty.call(obj, key)) fail(n, `Duplicate key: ${key}`);
    const valueColumn = level + content.indexOf(':') + 2;
    const rest = clean(match![2], n, valueColumn + 1).trim();
    if (rest === '|' || rest === '>') obj[key] = blockScalar(level, rest);
    else if (rest) { const rawValue = content.slice(content.indexOf(':') + 1); obj[key] = scalar(rawValue, n, valueColumn); }
    else { skip(); const sameLevelSequence = i < lines.length && indent(i) === level && /^-(?:\s|$)/.test(lines[i].slice(level)); obj[key] = i < lines.length && (indent(i) > level || sameLevelSequence) ? parseBlock(indent(i), sameLevelSequence) : null; }
  }
  let depth = 0;
  function parseBlock(level: number, indentless = false): unknown {
    if (++depth > 64) fail(i, 'Maximum YAML nesting depth exceeded');
    const sequence = /^-(?:\s|$)/.test(lines[i].slice(level)); const out: unknown[] = []; const obj: Record<string, unknown> = Object.create(null);
    while (i < lines.length) {
      skip(); if (i >= lines.length || indent(i) < level) break;
      if (indent(i) !== level) fail(i, 'Unexpected indentation', indent(i) + 1);
      if (sequence && indentless && !/^-(?:\s|$)/.test(lines[i].slice(level))) break;
      const n = i++; const content = lines[n].slice(level);
      if (sequence) {
        if (!/^-(?:\s|$)/.test(content)) fail(n, 'Mixed sequence and mapping');
        const rawRest = content.slice(1); const item = rawRest.trimStart();
        const compactMapping = /^[A-Za-z_][A-Za-z0-9_-]*:(?:\s|$)/.test(item);
        const rest = compactMapping ? item : clean(rawRest, n, level + 2).trimStart();
        const itemLevel = level + content.indexOf(rest);
        if (!rest) { skip(); out.push(i < lines.length && indent(i) > level ? parseBlock(indent(i)) : null); }
        else if (rest === '|' || rest === '>') out.push(blockScalar(level, rest));
        else if (compactMapping) {
          const item: Record<string, unknown> = Object.create(null); mappingEntry(item, rest, itemLevel, n);
          while (true) { skip(); if (i >= lines.length || indent(i) <= level) break; if (indent(i) !== itemLevel) fail(i, 'Unexpected indentation', indent(i) + 1); const k = i++; mappingEntry(item, lines[k].slice(itemLevel), itemLevel, k); }
          out.push(item);
        } else out.push(scalar(rest, n, level + content.indexOf(rest) + 1));
      } else { if (/^-(?:\s|$)/.test(content)) fail(n, 'Mixed sequence and mapping'); mappingEntry(obj, content, level, n); }
    }
    depth--; return sequence ? out : obj;
  }
  skip(); if (i === lines.length) return null; if (indent(i) !== 0) fail(i, 'Root must not be indented');
  const result = parseBlock(0); skip(); if (i !== lines.length) fail(i, 'Unexpected content'); return result;
}
