'use strict';

const fs = require('node:fs');
const path = require('node:path');
const { isBuiltin, registerHooks } = require('node:module');
const { fileURLToPath } = require('node:url');
const root = fs.realpathSync(path.join(__dirname, '..'));
const marker = Symbol.for('agent-mesh.plan-pm-module-guard');

function local(file) {
  const relative = path.relative(root, file);
  if (relative === '..' || relative.startsWith('..' + path.sep) || path.isAbsolute(relative)) {
    throw new Error('Plan PM module outside the measured Bridge package: ' + file);
  }
  return file;
}

function fileUrl(url) {
  if (!url.startsWith('file:')) throw new Error('Plan PM module must use a local file URL: ' + url);
  return fileURLToPath(url);
}

function resolved(url) {
  if (url.startsWith('node:') && isBuiltin(url)) return;
  const expected = local(fileUrl(url));
  const actual = local(fs.realpathSync(expected));
  if (path.relative(expected, actual) || !['.js', '.cjs', '.json'].includes(path.extname(actual))) {
    throw new Error('Plan PM module redirects or uses an unsupported format: ' + expected);
  }
  const trace = process.env.MESH_PM_MODULE_TRACE;
  if (trace) fs.appendFileSync(trace, JSON.stringify({ pid: process.pid, file: actual }) + '\n');
}

if (typeof registerHooks !== 'function') throw new Error('Plan PM needs synchronous Node module guards.');
registerHooks({
  resolve(specifier, context, nextResolve) {
    if (!isBuiltin(specifier)) {
      if (specifier.startsWith('file:')) local(fileUrl(specifier));
      else if (path.isAbsolute(specifier)) local(path.resolve(specifier));
      else if (specifier === '.' || specifier === '..' || specifier.startsWith('./') || specifier.startsWith('../')) {
        if (!context.parentURL) throw new Error('Plan PM relative module has no package parent.');
        const parent = local(fileUrl(context.parentURL));
        local(path.resolve(path.dirname(parent), specifier));
      } else {
        throw new Error('Plan PM bare dependency is not a Node built-in: ' + specifier);
      }
    }
    const result = nextResolve(specifier, context);
    resolved(result.url);
    return result;
  },
  load(url, context, nextLoad) {
    resolved(url);
    return nextLoad(url, context);
  },
});
Object.defineProperty(globalThis, marker, { value: root });
