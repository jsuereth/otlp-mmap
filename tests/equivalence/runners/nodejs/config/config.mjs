import { readFileSync } from 'node:fs';
import { SeverityNumber } from '@opentelemetry/api-logs';
import { isMap, isPair, isScalar, isSeq, parseDocument, Scalar } from 'yaml';

/**
 * Check whether an environment variable name is valid per OTel 1.0 config spec:
 * [A-Za-z_][A-Za-z0-9_]*
 */
export function isValidEnvName(name) {
  return /^[A-Za-z_][A-Za-z0-9_]*$/.test(name);
}

/**
 * Single-pass OTel 1.0 environment variable substitution:
 * - $$ -> literal $
 * - ${VAR} -> lookup(VAR), or null if unset and entire scalar is ${VAR}
 * - ${VAR:-default} -> lookup(VAR) if set & non-empty, else default
 * - Single-pass: substituted values are never re-scanned.
 *
 * @param {string} input
 * @param {(name: string) => string | undefined} lookup
 * @returns {{ value: string, resolvedNull: boolean }}
 */
export function substituteString(input, lookup) {
  let out = '';
  let i = 0;
  let allNull = true;
  let sawExpr = false;

  while (i < input.length) {
    if (input[i] !== '$') {
      allNull = false;
      out += input[i];
      i += 1;
      continue;
    }
    if (i + 1 < input.length && input[i + 1] === '$') {
      allNull = false;
      out += '$';
      i += 2;
      continue;
    }
    if (i + 1 < input.length && input[i + 1] === '{') {
      const end = input.indexOf('}', i + 2);
      if (end >= 0) {
        const expr = input.slice(i + 2, end);
        let name = expr;
        let defVal = '';
        let hasDef = false;
        const sepIdx = expr.indexOf(':-');
        if (sepIdx >= 0) {
          name = expr.slice(0, sepIdx);
          defVal = expr.slice(sepIdx + 2);
          hasDef = true;
        }
        if (isValidEnvName(name)) {
          sawExpr = true;
          const val = lookup(name);
          const isSet = val !== undefined;
          if (isSet && val !== '') {
            allNull = false;
            out += val;
          } else if (hasDef) {
            allNull = false;
            out += defVal;
          } else if (isSet) {
            // Explicitly set to empty string: keep empty, not null if part of larger string
            if (input.length > end - i + 1) {
              allNull = false;
            }
          }
          i = end + 1;
          continue;
        }
      }
    }
    allNull = false;
    out += input[i];
    i += 1;
  }

  return {
    value: out,
    resolvedNull: sawExpr && allNull && out.length === 0,
  };
}

/**
 * Infer a typed JS scalar value from an unquoted substituted string.
 */
function inferUnquotedScalar(s) {
  if (s === 'true') return true;
  if (s === 'false') return false;
  if (s === 'null' || s === '~' || s === '') return null;
  if (/^[+-]?\d+$/.test(s)) {
    const n = Number(s);
    if (Number.isSafeInteger(n)) return n;
  }
  if (/^[+-]?(\d+\.\d*|\.\d+|\d+)([eE][+-]?\d+)?$/.test(s)) {
    const f = Number(s);
    if (Number.isFinite(f)) return f;
  }
  return s;
}

/**
 * Recursively performs AST-level scalar environment substitution on YAML value nodes.
 * Mapping keys remain literal.
 */
function substituteYamlNode(node, lookup) {
  if (!node) return;
  if (isMap(node)) {
    for (const item of node.items) {
      if (isPair(item)) {
        substituteYamlNode(item.value, lookup);
      }
    }
    return;
  }
  if (isSeq(node)) {
    for (const item of node.items) {
      substituteYamlNode(item, lookup);
    }
    return;
  }
  if (isScalar(node)) {
    if (typeof node.value !== 'string' || !node.value.includes('$')) {
      return;
    }
    const wasQuoted =
      node.type === Scalar.QUOTE_DOUBLE ||
      node.type === Scalar.QUOTE_SINGLE ||
      node.type === Scalar.BLOCK_LITERAL ||
      node.type === Scalar.BLOCK_FOLDED;
    const { value, resolvedNull } = substituteString(node.value, lookup);
    if (resolvedNull && !wasQuoted) {
      node.value = null;
      return;
    }
    if (wasQuoted) {
      node.value = value;
    } else {
      node.value = inferUnquotedScalar(value);
    }
  }
}

/**
 * Parse OTel 1.0 declarative YAML config text with single-pass scalar env substitution.
 *
 * @param {string} rawText
 * @param {(name: string) => string | undefined} [lookup]
 * @returns {Record<string, any>}
 */
export function parseConfig(rawText, lookup = (k) => process.env[k]) {
  const doc = parseDocument(rawText);
  if (doc.errors && doc.errors.length > 0) {
    throw new Error(`YAML parse error: ${doc.errors.map((e) => e.message).join('; ')}`);
  }
  substituteYamlNode(doc.contents, lookup);
  const parsed = doc.toJS();
  return parsed && typeof parsed === 'object' ? parsed : {};
}

/**
 * Load and parse an OTel 1.0 declarative YAML config file.
 *
 * @param {string} filePath
 * @param {(name: string) => string | undefined} [lookup]
 * @returns {Record<string, any>}
 */
export function loadConfigFile(filePath, lookup = (k) => process.env[k]) {
  const raw = readFileSync(filePath, 'utf8');
  return parseConfig(raw, lookup);
}

function coerceEntryValue(entry) {
  const rawVal = entry?.value;
  if (rawVal === null || rawVal === undefined) {
    return undefined;
  }
  const type = typeof entry?.type === 'string' ? entry.type.trim().toLowerCase() : '';

  switch (type) {
    case 'string':
      return String(rawVal);
    case 'bool': {
      if (typeof rawVal === 'boolean') return rawVal;
      const s = String(rawVal).trim().toLowerCase();
      if (s === 'true' || s === '1') return true;
      if (s === 'false' || s === '0') return false;
      return undefined;
    }
    case 'int': {
      const n = typeof rawVal === 'number' ? Math.trunc(rawVal) : Number.parseInt(String(rawVal).trim(), 10);
      return Number.isNaN(n) ? undefined : n;
    }
    case 'double': {
      const f = typeof rawVal === 'number' ? rawVal : Number.parseFloat(String(rawVal).trim());
      return Number.isNaN(f) ? undefined : f;
    }
    case 'string_array':
      return Array.isArray(rawVal) ? rawVal.map((v) => String(v)) : undefined;
    case 'bool_array':
      return Array.isArray(rawVal)
        ? rawVal.map((v) => (typeof v === 'boolean' ? v : String(v).trim().toLowerCase() === 'true'))
        : undefined;
    case 'int_array':
      return Array.isArray(rawVal)
        ? rawVal
            .map((v) => (typeof v === 'number' ? Math.trunc(v) : Number.parseInt(String(v).trim(), 10)))
            .filter((n) => !Number.isNaN(n))
        : undefined;
    case 'double_array':
      return Array.isArray(rawVal)
        ? rawVal
            .map((v) => (typeof v === 'number' ? v : Number.parseFloat(String(v).trim())))
            .filter((f) => !Number.isNaN(f))
        : undefined;
    default:
      break;
  }

  // Untyped: return already-typed YAML value (string/boolean/number/array)
  if (Array.isArray(rawVal)) {
    return rawVal;
  }
  if (typeof rawVal === 'boolean' || typeof rawVal === 'number' || typeof rawVal === 'string') {
    return rawVal;
  }
  return String(rawVal);
}

/**
 * Parse resource.attributes_list and resource.attributes with structured attributes
 * taking precedence over attributes_list (per OTel 1.0 spec).
 *
 * @param {Record<string, any> | null | undefined} resourceCfg
 * @returns {Record<string, any>}
 */
export function parseResourceAttributes(resourceCfg) {
  if (!resourceCfg || typeof resourceCfg !== 'object') {
    return {};
  }
  const out = {};

  // 1. attributes_list (comma-separated key=value with percent-decoding)
  if (typeof resourceCfg.attributes_list === 'string' && resourceCfg.attributes_list.trim() !== '') {
    for (const rawPair of resourceCfg.attributes_list.split(',')) {
      const pair = rawPair.trim();
      if (!pair) continue;
      const eqIdx = pair.indexOf('=');
      if (eqIdx < 0) continue;
      const k = pair.slice(0, eqIdx).trim();
      let v = pair.slice(eqIdx + 1).trim();
      try {
        v = decodeURIComponent(v);
      } catch {
        // Keep raw value if not valid percent-encoding
      }
      if (k !== '') {
        out[k] = v;
      }
    }
  }

  // 2. structured attributes (higher precedence than attributes_list)
  if (Array.isArray(resourceCfg.attributes)) {
    for (const entry of resourceCfg.attributes) {
      if (!entry || typeof entry.name !== 'string' || entry.name === '') continue;
      const coerced = coerceEntryValue(entry);
      if (coerced !== undefined) {
        out[entry.name] = coerced;
      }
    }
  }

  return out;
}

const SEVERITY_MAP = {
  trace: SeverityNumber.TRACE,
  trace1: SeverityNumber.TRACE,
  trace2: SeverityNumber.TRACE2,
  trace3: SeverityNumber.TRACE3,
  trace4: SeverityNumber.TRACE4,
  debug: SeverityNumber.DEBUG,
  debug1: SeverityNumber.DEBUG,
  debug2: SeverityNumber.DEBUG2,
  debug3: SeverityNumber.DEBUG3,
  debug4: SeverityNumber.DEBUG4,
  info: SeverityNumber.INFO,
  info1: SeverityNumber.INFO,
  info2: SeverityNumber.INFO2,
  info3: SeverityNumber.INFO3,
  info4: SeverityNumber.INFO4,
  warn: SeverityNumber.WARN,
  warn1: SeverityNumber.WARN,
  warn2: SeverityNumber.WARN2,
  warn3: SeverityNumber.WARN3,
  warn4: SeverityNumber.WARN4,
  error: SeverityNumber.ERROR,
  error1: SeverityNumber.ERROR,
  error2: SeverityNumber.ERROR2,
  error3: SeverityNumber.ERROR3,
  error4: SeverityNumber.ERROR4,
  fatal: SeverityNumber.FATAL,
  fatal1: SeverityNumber.FATAL,
  fatal2: SeverityNumber.FATAL2,
  fatal3: SeverityNumber.FATAL3,
  fatal4: SeverityNumber.FATAL4,
};

/**
 * Parse an OTel YAML severity value (string name or integer 0..24) to SeverityNumber.
 *
 * @param {unknown} raw
 * @returns {number | undefined}
 */
export function parseSeverity(raw) {
  if (raw === null || raw === undefined) return undefined;
  if (typeof raw === 'number' && Number.isInteger(raw) && raw >= 0 && raw <= 24) {
    return raw;
  }
  const s = String(raw).trim();
  if (s === '') return undefined;
  if (/^\d+$/.test(s)) {
    const num = Number.parseInt(s, 10);
    if (num >= 0 && num <= 24) return num;
  }
  return SEVERITY_MAP[s.toLowerCase()];
}

function toAsciiLower(str) {
  let out = '';
  for (let i = 0; i < str.length; i += 1) {
    const c = str.charCodeAt(i);
    if (c >= 65 && c <= 90) {
      out += String.fromCharCode(c + 32);
    } else {
      out += str[i];
    }
  }
  return out;
}

/**
 * Evaluate OpenTelemetry glob wildcards (* and ?).
 *
 * @param {string} pattern
 * @param {string} text
 * @param {boolean} [caseInsensitiveAscii=false]
 * @returns {boolean}
 */
export function matchGlob(pattern, text, caseInsensitiveAscii = false) {
  const pChars = Array.from(caseInsensitiveAscii ? toAsciiLower(pattern) : pattern);
  const tChars = Array.from(caseInsensitiveAscii ? toAsciiLower(text) : text);

  let pi = 0;
  let ti = 0;
  let starIdx = -1;
  let matchIdx = 0;

  while (ti < tChars.length) {
    if (pi < pChars.length && (pChars[pi] === '?' || pChars[pi] === tChars[ti])) {
      pi += 1;
      ti += 1;
    } else if (pi < pChars.length && pChars[pi] === '*') {
      starIdx = pi;
      matchIdx = ti;
      pi += 1;
    } else if (starIdx !== -1) {
      pi = starIdx + 1;
      matchIdx += 1;
      ti = matchIdx;
    } else {
      return false;
    }
  }
  while (pi < pChars.length && pChars[pi] === '*') {
    pi += 1;
  }
  return pi === pChars.length;
}
