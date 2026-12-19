#!/usr/bin/env node
/**
 * sync.mjs — copy one PostgreSQL database into another, end to end, without losing data.
 *
 * Generic: works for ANY two Postgres databases (local, remote, Docker, managed).
 * No npm dependencies. Needs the Postgres client tools (pg_dump, pg_restore, psql)
 * installed somewhere on the machine; the script finds them and picks a version
 * that is new enough for both servers (pg_dump must be >= the source server).
 *
 * USAGE
 *   node sync.mjs                                   # everything from .env
 *   node sync.mjs --source <url> --target <url>     # flags override .env
 *   node sync.mjs --dump-only                       # just make a dump of the source
 *   node sync.mjs --from-dump <dir>                 # restore an earlier dump into the target
 *   node sync.mjs --dry-run                         # show the plan, change nothing
 *
 *   URLs look like postgresql://user:pass@host:5432/dbname?sslmode=require
 *   (Prisma-style "?schema=public" is accepted and stripped.)
 *
 * CONFIGURATION — .env next to this script (see .env.example). Flags win over .env.
 *   SOURCE_DATABASE_URL  --source <url>        database to copy FROM (read only, never modified)
 *   TARGET_DATABASE_URL  --target <url>        database to copy INTO
 *   JOBS                 --jobs <n>            parallel pg_dump/pg_restore workers (default: cpus-1, max 8,
 *                                              and capped by the servers' free connection slots)
 *   RETRIES              --retries <n>         attempts per step before giving up (default 3)
 *   RETRY_DELAY          --retry-delay <sec>   wait before the 1st retry, doubles each time (default 20, max 300)
 *   CONNECT_TIMEOUT      --connect-timeout <s> libpq connect timeout added to both URLs (default 30)
 *   LOCK_TIMEOUT         --lock-timeout <sec>  how long the final swap may wait for locks (default 30)
 *   COMPRESSION          --compression <0-9>   dump compression level (default 6)
 *   VERIFY               --verify <mode>       counts (default) | checksum (slower, hashes every row) | none
 *   ANALYZE              --no-analyze          run ANALYZE on the new copy before the swap (default true)
 *   ALLOW_SHRINK         --allow-shrink        allow the target to end up with fewer rows/tables than it has now
 *   TARGET_BACKUP        --no-target-backup    back up the target before anything else (default true)
 *   KEEP_OLD             --drop-old            keep <target>_old_<ts> after the swap (default true)
 *   KEEP_OWNER           --keep-owner          keep original owners/GRANTs (default: --no-owner --no-privileges)
 *   STRATEGY             --in-place            swap (default) | in-place (restore --clean straight into target)
 *   MAINT_DB             --maint-db <name>     maintenance db on the target server (default postgres)
 *   WORK_DIR             --work-dir <dir>      dumps, backups, logs (default ./work next to this script)
 *   PG_BIN               --pg-bin <dir>        force a pg_dump/pg_restore/psql directory
 *   CLEAN_WORK           --clean-work          delete the run's work directory after success
 *   FORCE                --force               continue past non-fatal warnings without asking
 *   YES                  --yes                 do not ask for confirmation
 *                        --dry-run, --help
 *
 * HOW IT STAYS SAFE (default "swap" strategy)
 *   1. preflight: connect to both, check versions, extensions, privileges, disk, connection slots,
 *      and refuse if the target currently looks BIGGER than the source (wrong direction?)
 *   2. back up the TARGET database to <work-dir>/<ts>/target-backup  (pg_dump -Fd)  ← retried
 *   3. dump the SOURCE database to <work-dir>/<ts>/source-dump        (pg_dump -Fd -j N) ← retried
 *   4. check both dumps are readable (pg_restore --list)
 *   5. restore into a NEW staging database  <target>_sync_<ts>         (pg_restore -j N) ← retried
 *   6. ANALYZE the staging copy
 *   7. verify: per-table row counts (or checksums) of staging vs source; missing tables = stop
 *   8. atomic swap (single transaction): rename <target> -> <target>_old_<ts>, staging -> <target> ← retried
 *   9. post-swap check that <target> now holds the verified copy; write summary.json
 *   The old target database is KEPT (renamed, connections disabled) unless KEEP_OLD=false / --drop-old.
 *   Nothing is dropped or overwritten before the new copy has been restored and verified.
 *   Ctrl-C during dump/restore kills the running tool and leaves the target untouched.
 *   A lock file prevents two runs from working on the same work dir at once.
 *
 * ROLLBACK (swap strategy) — printed again at the end of every run:
 *   ALTER DATABASE "<target>" RENAME TO "<target>_bad";
 *   ALTER DATABASE "<target>_old_<ts>" RENAME TO "<target>";
 *   ALTER DATABASE "<target>" WITH ALLOW_CONNECTIONS true;
 */

import { spawn, spawnSync } from 'node:child_process';
import { promises as fs, existsSync, mkdirSync, createWriteStream, readdirSync, realpathSync, writeFileSync, unlinkSync, readFileSync } from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import readline from 'node:readline/promises';
import { stdin, stdout } from 'node:process';
import { fileURLToPath } from 'node:url';

const SCRIPT_DIR = path.dirname(fileURLToPath(import.meta.url));

// Load ./.env (same folder as this script). Existing environment variables are never overridden.
for (const f of [path.join(SCRIPT_DIR, '.env')]) {
  if (!existsSync(f)) continue;
  try { process.loadEnvFile(f); }
  catch (e) { console.error(`could not load ${f}: ${e.message}`); process.exit(1); }
}

// ---------------------------------------------------------------------------
// CLI / env parsing
// ---------------------------------------------------------------------------

const HELP = /\/\*\*([\s\S]*?)\*\//.exec(readFileSync(new URL(import.meta.url), 'utf8'))[1]
  .split('\n').map((l) => l.replace(/^\s*\*\s?/, '')).join('\n');

const envBool = (name, dflt) => {
  const v = process.env[name];
  if (v == null || v === '') return dflt;
  return !/^(0|false|no|off)$/i.test(v.trim());
};
const envInt = (name, dflt) => {
  const v = parseInt(process.env[name] ?? '', 10);
  return Number.isFinite(v) ? v : dflt;
};

function parseArgs(argv) {
  const o = {
    source: process.env.SOURCE_DATABASE_URL || '',
    target: process.env.TARGET_DATABASE_URL || '',
    jobs: envInt('JOBS', Math.min(8, Math.max(1, os.cpus().length - 1))),
    retries: envInt('RETRIES', 3),
    retryDelay: envInt('RETRY_DELAY', 20),
    connectTimeout: envInt('CONNECT_TIMEOUT', 30),
    lockTimeout: envInt('LOCK_TIMEOUT', 30),
    compression: envInt('COMPRESSION', 6),
    verify: (process.env.VERIFY || 'counts').toLowerCase(),
    analyze: envBool('ANALYZE', true),
    allowShrink: envBool('ALLOW_SHRINK', false),
    targetBackup: envBool('TARGET_BACKUP', true),
    keepOld: envBool('KEEP_OLD', true),
    keepOwner: envBool('KEEP_OWNER', false),
    inPlace: (process.env.STRATEGY || 'swap').toLowerCase() === 'in-place',
    maintDb: process.env.MAINT_DB || 'postgres',
    workDir: path.resolve(process.env.WORK_DIR || path.join(SCRIPT_DIR, 'work')),
    pgBin: process.env.PG_BIN || '',
    cleanWork: envBool('CLEAN_WORK', false),
    force: envBool('FORCE', false),
    yes: envBool('YES', false),
    dumpOnly: false,
    fromDump: '',
    dryRun: false,
  };
  const need = (i, flag) => {
    if (i + 1 >= argv.length) die(`${flag} needs a value`);
    return argv[i + 1];
  };
  const int = (i, flag, min = 0) => {
    const v = parseInt(need(i, flag), 10);
    if (!Number.isFinite(v) || v < min) die(`${flag} must be an integer >= ${min}`);
    return v;
  };
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    switch (a) {
      case '--source': o.source = need(i, a); i++; break;
      case '--target': o.target = need(i, a); i++; break;
      case '--jobs': o.jobs = int(i, a, 1); i++; break;
      case '--retries': o.retries = int(i, a, 1); i++; break;
      case '--retry-delay': o.retryDelay = int(i, a, 0); i++; break;
      case '--connect-timeout': o.connectTimeout = int(i, a, 1); i++; break;
      case '--lock-timeout': o.lockTimeout = int(i, a, 1); i++; break;
      case '--compression': o.compression = int(i, a, 0); i++; break;
      case '--verify': o.verify = need(i, a).toLowerCase(); i++; break;
      case '--work-dir': o.workDir = path.resolve(need(i, a)); i++; break;
      case '--pg-bin': o.pgBin = need(i, a); i++; break;
      case '--maint-db': o.maintDb = need(i, a); i++; break;
      case '--from-dump': o.fromDump = path.resolve(need(i, a)); i++; break;
      case '--dump-only': o.dumpOnly = true; break;
      case '--in-place': o.inPlace = true; break;
      case '--keep-owner': o.keepOwner = true; break;
      case '--no-analyze': o.analyze = false; break;
      case '--allow-shrink': o.allowShrink = true; break;
      case '--no-target-backup': o.targetBackup = false; break;
      case '--drop-old': o.keepOld = false; break;
      case '--clean-work': o.cleanWork = true; break;
      case '--force': o.force = true; break;
      case '--yes': case '-y': o.yes = true; break;
      case '--dry-run': o.dryRun = true; break;
      case '-h': case '--help': console.log(HELP); process.exit(0);
      default:
        if (a.startsWith('--') && a.includes('=')) {
          const [k, v] = a.split(/=(.*)/s);
          argv.splice(i, 1, k, v); i--; break;
        }
        die(`unknown argument: ${a}\n\nRun with --help for usage.`);
    }
  }
  if (!['counts', 'checksum', 'none'].includes(o.verify)) die(`--verify must be counts, checksum or none (got "${o.verify}")`);
  if (o.compression > 9) die('--compression must be 0-9');
  o.retries = Math.max(1, o.retries);
  return o;
}

// ---------------------------------------------------------------------------
// small helpers
// ---------------------------------------------------------------------------

const C = {
  dim: (s) => `\x1b[2m${s}\x1b[0m`,
  bold: (s) => `\x1b[1m${s}\x1b[0m`,
  red: (s) => `\x1b[31m${s}\x1b[0m`,
  green: (s) => `\x1b[32m${s}\x1b[0m`,
  yellow: (s) => `\x1b[33m${s}\x1b[0m`,
  cyan: (s) => `\x1b[36m${s}\x1b[0m`,
};
let LOG_FILE = null;
const toLog = (s) => { if (LOG_FILE) { try { writeFileSync(LOG_FILE, `[${new Date().toISOString()}] ${s.replace(/\x1b\[[0-9;]*m/g, '')}\n`, { flag: 'a' }); } catch { /* ignore */ } } };
const log = (s = '') => { console.log(s); toLog(s); };
const warn = (s) => log(C.yellow(`! ${s}`));
const ok = (s) => log(C.green(`✓ ${s}`));
const step = (s) => log(`\n${C.bold(C.cyan(`▶ ${s}`))}`);
function die(msg, code = 1) {
  const m = `\n✗ ${msg}`;
  console.error(C.red(m)); toLog(m);
  releaseLock();
  process.exit(code);
}

const PRISMA_ONLY_PARAMS = new Set([
  'schema', 'connection_limit', 'pool_timeout', 'pgbouncer', 'sslaccept',
  'socket_timeout', 'statement_cache_size', 'sslidentity', 'sslpassword', 'sslcert',
]);

/** Parse a postgres URL; strip ORM-only params libpq rejects; add timeouts/keepalives for long runs. */
function parseDbUrl(raw, label) {
  if (!raw) die(`missing ${label} database URL`);
  let u;
  try { u = new URL(raw); } catch { die(`${label}: not a valid URL: ${redact(raw)}`); }
  if (!/^postgres(ql)?:$/.test(u.protocol)) die(`${label}: URL must start with postgresql://`);
  for (const k of [...u.searchParams.keys()]) if (PRISMA_ONLY_PARAMS.has(k)) u.searchParams.delete(k);
  const defaults = {
    connect_timeout: String(opts.connectTimeout), application_name: 'db-sync',
    keepalives: '1', keepalives_idle: '30', keepalives_interval: '10', keepalives_count: '6',
  };
  for (const [k, v] of Object.entries(defaults)) if (!u.searchParams.has(k)) u.searchParams.set(k, v);
  const db = decodeURIComponent(u.pathname.replace(/^\//, ''));
  if (!db) die(`${label}: URL has no database name (…/dbname)`);
  return { url: u.toString(), db, host: u.hostname, port: u.port || '5432', user: decodeURIComponent(u.username) };
}
function withDb(url, db) {
  const u = new URL(url);
  u.pathname = '/' + encodeURIComponent(db);
  return u.toString();
}
function redact(url) {
  try {
    const u = new URL(url);
    if (u.password) u.password = '*****';
    for (const k of ['connect_timeout', 'application_name', 'keepalives', 'keepalives_idle', 'keepalives_interval', 'keepalives_count']) u.searchParams.delete(k);
    return u.toString();
  } catch { return url; }
}
const qi = (s) => `"${String(s).replace(/"/g, '""')}"`;    // quote identifier
const ql = (s) => `'${String(s).replace(/'/g, "''")}'`;    // quote literal
const ts = () => new Date().toISOString().replace(/[-:]/g, '').replace(/\..*/, '').replace('T', '-');
const human = (n) => {
  if (n == null || Number.isNaN(n)) return '?';
  const u = ['B', 'KB', 'MB', 'GB', 'TB']; let i = 0; let v = Number(n);
  while (v >= 1024 && i < u.length - 1) { v /= 1024; i++; }
  return `${v.toFixed(v >= 100 || i === 0 ? 0 : 1)} ${u[i]}`;
};
const elapsed = (t0) => {
  const s = Math.round((Date.now() - t0) / 1000);
  return s < 60 ? `${s}s` : `${Math.floor(s / 60)}m${String(s % 60).padStart(2, '0')}s`;
};
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const fmtNum = (n) => Number(n).toLocaleString('en-US');

async function dirSize(dir) {
  let total = 0;
  const stack = [dir];
  while (stack.length) {
    const d = stack.pop();
    let ents = [];
    try { ents = await fs.readdir(d, { withFileTypes: true }); } catch { continue; }
    for (const e of ents) {
      const p = path.join(d, e.name);
      if (e.isDirectory()) stack.push(p);
      else { try { total += (await fs.stat(p)).size; } catch { /* ignore */ } }
    }
  }
  return total;
}

async function confirm(question) {
  if (opts.yes) return true;
  if (!stdin.isTTY) die('not running in a terminal; pass --yes (YES=true) to skip confirmation and --force (FORCE=true) to accept warnings');
  const rl = readline.createInterface({ input: stdin, output: stdout });
  const a = (await rl.question(`${question} [y/N] `)).trim().toLowerCase();
  rl.close();
  toLog(`prompt: ${question} -> ${a}`);
  return a === 'y' || a === 'yes';
}

/** Non-fatal problem: continue with --force, otherwise ask (or abort when --yes without --force). */
async function gate(problem) {
  warn(problem);
  if (opts.force) { log(C.dim('  continuing because of --force')); return; }
  if (opts.yes) die(`${problem}\n  Re-run with --force (FORCE=true) to continue anyway.`);
  if (!(await confirm('  Continue anyway?'))) die('aborted by user');
}

// ---------------------------------------------------------------------------
// retry + interrupt handling
// ---------------------------------------------------------------------------

let aborting = false;
let currentChild = null;
let swapDone = false;
process.on('SIGINT', onSignal); process.on('SIGTERM', onSignal);
function onSignal(sig) {
  if (aborting) return;
  aborting = true;
  log(C.red(`\n${sig} received — stopping. ${swapDone ? 'The swap had already completed.' : 'The target database has NOT been modified.'}`));
  if (currentChild) { try { currentChild.kill('SIGTERM'); } catch { /* ignore */ } }
  setTimeout(() => { releaseLock(); process.exit(130); }, 1500);
}

const TRANSIENT_RE = /could not connect|connection (refused|reset|timed out|terminated|closed)|server closed the connection|timeout expired|could not translate host name|no route to host|network is unreachable|too many clients|too many connections|the database system is (starting|shutting)|SSL SYSCALL error|EOF detected|canceling statement due to|deadlock detected|lock timeout|could not receive data|could not send data|broken pipe|terminating connection due to administrator command/i;

/**
 * Run `fn` up to opts.retries times. `fn` may return {ok:true,...} or {ok:false, transient, reason}.
 * Non-transient failures stop immediately unless `always` is set. Delay doubles each retry.
 */
async function withRetry(name, fn, { always = false, onRetry } = {}) {
  let delay = Math.max(0, opts.retryDelay);
  let last = null;
  for (let attempt = 1; attempt <= opts.retries; attempt++) {
    if (aborting) die('aborted');
    const res = await fn(attempt);
    if (res.ok) return res;
    last = res;
    const more = attempt < opts.retries && (always || res.transient);
    warn(`${name}: attempt ${attempt}/${opts.retries} failed${res.reason ? ` — ${res.reason}` : ''}`);
    if (!more) break;
    log(C.dim(`  retrying in ${delay}s…`));
    await sleep(delay * 1000);
    delay = Math.min(300, Math.max(1, delay * 2));
    if (onRetry) await onRetry(attempt);
  }
  return last;
}

// ---------------------------------------------------------------------------
// lock file
// ---------------------------------------------------------------------------

let LOCK_PATH = null;
function acquireLock(dir) {
  LOCK_PATH = path.join(dir, '.lock');
  if (existsSync(LOCK_PATH)) {
    let info = {};
    try { info = JSON.parse(readFileSync(LOCK_PATH, 'utf8')); } catch { /* ignore */ }
    let alive = false;
    if (info.pid) { try { process.kill(info.pid, 0); alive = true; } catch { alive = false; } }
    if (alive) die(`another db-sync run (pid ${info.pid}, started ${info.started}) is using ${dir}. Wait for it or remove ${LOCK_PATH}.`);
    warn(`removing stale lock from pid ${info.pid ?? '?'} (${info.started ?? 'unknown time'})`);
  }
  writeFileSync(LOCK_PATH, JSON.stringify({ pid: process.pid, started: new Date().toISOString() }));
}
function releaseLock() {
  if (LOCK_PATH) { try { unlinkSync(LOCK_PATH); } catch { /* ignore */ } LOCK_PATH = null; }
}
process.on('exit', releaseLock);

// ---------------------------------------------------------------------------
// running external commands
// ---------------------------------------------------------------------------

function runCapture(cmd, args, { env } = {}) {
  const r = spawnSync(cmd, args, { encoding: 'utf8', env: { ...process.env, ...env }, maxBuffer: 1 << 30 });
  if (r.error) throw r.error;
  return { code: r.status, stdout: r.stdout ?? '', stderr: r.stderr ?? '' };
}

/** Run a long command, streaming output to the log file, with a progress ticker. */
function runLong(cmd, args, { progress, onLine }) {
  return new Promise((resolve, reject) => {
    toLog(`$ ${cmd} ${args.map((a) => redact(a)).join(' ')}`);
    const child = spawn(cmd, args, { stdio: ['ignore', 'pipe', 'pipe'], env: process.env });
    currentChild = child;
    let buf = ''; let tail = [];
    const feed = (chunk) => {
      buf += chunk;
      let i;
      while ((i = buf.indexOf('\n')) >= 0) {
        const line = buf.slice(0, i); buf = buf.slice(i + 1);
        toLog(`  | ${line}`);
        tail.push(line); if (tail.length > 50) tail.shift();
        onLine?.(line);
      }
    };
    child.stdout.on('data', (d) => feed(d.toString()));
    child.stderr.on('data', (d) => feed(d.toString()));
    const t0 = Date.now();
    const timer = progress && stdout.isTTY ? setInterval(async () => {
      try { stdout.write(`\r  ${C.dim(`… ${elapsed(t0)}  ${await progress()}`)}      `); } catch { /* ignore */ }
    }, 5000) : null;
    child.on('error', (e) => { clearInterval(timer); currentChild = null; reject(e); });
    child.on('close', (code, signal) => {
      clearInterval(timer); currentChild = null;
      if (buf) { toLog(`  | ${buf}`); tail.push(buf); onLine?.(buf); }
      if (timer) stdout.write('\r' + ' '.repeat(80) + '\r');
      resolve({ code, signal, seconds: Math.round((Date.now() - t0) / 1000), tail: tail.join('\n') });
    });
  });
}

// ---------------------------------------------------------------------------
// finding Postgres client tools
// ---------------------------------------------------------------------------

function expandStar(pattern) {
  // tiny glob: expands "*" path segments only
  const parts = pattern.split(path.sep).filter((p, i) => p !== '' || i === 0);
  let acc = [parts[0] === '' ? path.sep : parts[0]];
  for (const seg of parts.slice(1)) {
    const next = [];
    for (const base of acc) {
      if (seg === '*') {
        let ents = [];
        try { ents = readdirSync(base); } catch { continue; }
        for (const e of ents) next.push(path.join(base, e));
      } else next.push(path.join(base, seg));
    }
    acc = next;
  }
  return acc.filter((p) => existsSync(p));
}

function pgToolVersion(dir, tool) {
  const exe = path.join(dir, process.platform === 'win32' ? `${tool}.exe` : tool);
  if (!existsSync(exe)) return null;
  try {
    const r = runCapture(exe, ['--version']);
    const m = /\(PostgreSQL\)\s+(\d+)(?:\.(\d+))?/.exec(r.stdout);
    return m ? { exe, major: parseInt(m[1], 10), text: r.stdout.trim() } : null;
  } catch { return null; }
}

const safeRealpath = (p) => { try { return realpathSync(p); } catch { return p; } };

function findPgTools(minMajor, preferMajor = minMajor) {
  const home = os.homedir();
  const candidates = [];
  if (opts.pgBin) candidates.push(opts.pgBin);
  candidates.push(...(process.env.PATH || '').split(path.delimiter).filter(Boolean));
  for (const pat of [
    '/usr/lib/postgresql/*/bin', '/usr/pgsql-*/bin', '/usr/local/pgsql/bin',
    '/opt/homebrew/opt/postgresql@*/bin', '/usr/local/opt/postgresql@*/bin',
    '/Applications/Postgres.app/Contents/Versions/*/bin',
    path.join(home, '.local/*/bin'), path.join(home, '.local/*/*/bin'),
    path.join(home, 'micromamba/envs/*/bin'), path.join(home, 'miniconda3/envs/*/bin'),
    'C:\\Program Files\\PostgreSQL\\*\\bin',
  ]) candidates.push(...expandStar(pat));

  const seen = new Set();
  const found = [];
  for (const dir of candidates) {
    let real; try { real = realpathSync(dir); } catch { continue; }
    if (seen.has(real)) continue; seen.add(real);
    const d = pgToolVersion(real, 'pg_dump');
    if (!d) continue;
    const r = pgToolVersion(real, 'pg_restore');
    const p = pgToolVersion(real, 'psql');
    if (!r || !p) continue;
    found.push({ dir: real, major: d.major, text: d.text, pg_dump: d.exe, pg_restore: r.exe, psql: p.exe });
  }
  if (!found.length) die('pg_dump/pg_restore/psql not found. Install the PostgreSQL client tools or pass --pg-bin <dir>.');
  // Hard rule: pg_dump must be >= the source server. Soft rule: stay as close as possible to the
  // servers' versions (a much newer pg_dump emits SET statements an older server does not know).
  const usable = found.filter((f) => f.major >= minMajor).sort((a, b) => a.major - b.major);
  if (!usable.length) {
    die(`need PostgreSQL client tools version >= ${minMajor} (pg_dump must be at least as new as the source server).\n` +
      `  Found only: ${found.map((f) => `${f.major} at ${f.dir}`).join(', ')}\n` +
      `  Install a newer client and pass --pg-bin <dir>.`);
  }
  if (opts.pgBin) {
    const pref = usable.find((f) => f.dir === safeRealpath(opts.pgBin));
    if (pref) return pref;
    warn(`--pg-bin ${opts.pgBin} is too old for these servers; picking another client`);
  }
  return usable.find((f) => f.major >= preferMajor) ?? usable[usable.length - 1];
}

// ---------------------------------------------------------------------------
// psql helpers (every query retries on transient connection errors)
// ---------------------------------------------------------------------------

let TOOLS; // chosen tool set
let opts;

function psqlOnce(url, sql, settings = []) {
  const pre = settings.map((s) => `set ${s};`).join(' ');
  const r = runCapture(TOOLS.psql, ['-X', '-q', '-A', '-t', '-F', '\t', '-v', 'ON_ERROR_STOP=1', '--dbname', url, '-c', `${pre}${sql}`]);
  return { ...r, stdout: r.stdout.replace(/\n$/, '') };
}
async function psql(url, sql, { allowFail = false, settings = [] } = {}) {
  let r;
  let delay = Math.max(1, opts.retryDelay);
  for (let attempt = 1; attempt <= opts.retries; attempt++) {
    r = psqlOnce(url, sql, settings);
    if (r.code === 0 || !TRANSIENT_RE.test(r.stderr)) break;
    if (attempt === opts.retries) break;
    warn(`database call failed (${r.stderr.trim().split('\n')[0]}); retry ${attempt}/${opts.retries - 1} in ${delay}s`);
    await sleep(delay * 1000); delay = Math.min(300, delay * 2);
  }
  if (r.code !== 0 && !allowFail) {
    throw new Error(`psql failed on ${redact(url)}:\n${r.stderr.trim()}\nSQL: ${sql.slice(0, 500)}`);
  }
  return r;
}
const psqlRows = async (url, sql, o) => (await psql(url, sql, o)).stdout.split('\n').filter((l) => l !== '').map((l) => l.split('\t'));
const psqlOne = async (url, sql, o) => (await psql(url, sql, o)).stdout.split('\n')[0] ?? '';

async function probe(url, label) {
  const r = await psql(url, 'select 1', { allowFail: true });
  if (r.code !== 0) die(`cannot connect to ${label} ${redact(url)}\n${r.stderr.trim()}`);
}

async function dbInfo(url) {
  const [v, user, enc, collate, ctype, size, sup, createdb, maxConn, usedConn, reserved] = (await psqlRows(url, `
    select current_setting('server_version_num'), current_user,
           pg_encoding_to_char(d.encoding), d.datcollate, d.datctype,
           pg_database_size(d.oid),
           (select rolsuper from pg_roles where rolname = current_user),
           (select rolcreatedb from pg_roles where rolname = current_user),
           current_setting('max_connections'),
           (select count(*) from pg_stat_activity),
           current_setting('superuser_reserved_connections')
    from pg_database d where d.datname = current_database()`))[0];
  const [tables, approxRows] = (await psqlRows(url, `
    select count(*), coalesce(sum(greatest(c.reltuples, 0)), 0)::bigint
    from pg_class c join pg_namespace n on n.oid = c.relnamespace
    where c.relkind in ('r','p') and n.nspname not in ('pg_catalog','information_schema') and n.nspname not like 'pg_toast%'`))[0];
  const exts = (await psqlRows(url, 'select extname, extversion from pg_extension order by 1')).map(([n, v2]) => ({ name: n, version: v2 }));
  const vnum = parseInt(v, 10);
  return {
    versionNum: vnum, major: Math.floor(vnum / 10000), versionText: await psqlOne(url, 'show server_version'),
    user, encoding: enc, collate, ctype, size: Number(size), superuser: sup === 't', createdb: createdb === 't',
    tables: parseInt(tables, 10), approxRows: Number(approxRows), exts,
    freeConnections: Math.max(0, parseInt(maxConn, 10) - parseInt(usedConn, 10) - parseInt(reserved || '3', 10)),
  };
}

/** List of user tables (schema, name) excluding partition children and extension-owned tables. */
async function userTables(url) {
  return psqlRows(url, `
    select n.nspname, c.relname
    from pg_class c join pg_namespace n on n.oid = c.relnamespace
    where c.relkind in ('r','p')
      and n.nspname not in ('pg_catalog','information_schema') and n.nspname not like 'pg_toast%'
      and not c.relispartition
      and not exists (select 1 from pg_depend d where d.classid = 'pg_class'::regclass and d.objid = c.oid and d.deptype = 'e')
    order by 1, 2`);
}

// Session settings that make row text output identical on both servers (used by checksum mode).
const CANON = ["datestyle = 'ISO, YMD'", 'extra_float_digits = 3', "timezone = 'UTC'", "bytea_output = 'hex'", "intervalstyle = 'postgres'", 'statement_timeout = 0'];

/** Map "schema.table" -> {count, hash?} */
async function tableStats(url, tables, mode) {
  const out = new Map();
  const batch = mode === 'checksum' ? 25 : 200;
  for (let i = 0; i < tables.length; i += batch) {
    const slice = tables.slice(i, i + batch);
    const sql = slice.map(([s, t]) => mode === 'checksum'
      ? `select ${ql(`${s}.${t}`)}, count(*)::text, coalesce(sum(hashtext(t::text)), 0)::text from ${qi(s)}.${qi(t)} t`
      : `select ${ql(`${s}.${t}`)}, count(*)::text, '' from ${qi(s)}.${qi(t)}`).join('\nunion all\n');
    for (const [k, c, h] of await psqlRows(url, sql, { settings: CANON })) out.set(k, { count: Number(c), hash: h });
    if (stdout.isTTY && tables.length > batch) stdout.write(`\r  ${C.dim(`… ${Math.min(i + batch, tables.length)}/${tables.length} tables`)}   `);
  }
  if (stdout.isTTY && tables.length > batch) stdout.write('\r' + ' '.repeat(60) + '\r');
  return out;
}

async function dumpReadable(dir) {
  const r = runCapture(TOOLS.pg_restore, ['--list', dir]);
  if (r.code !== 0) return { ok: false, reason: r.stderr.trim().split('\n')[0] };
  const entries = r.stdout.split('\n').filter((l) => /^\d+;/.test(l)).length;
  const tableData = r.stdout.split('\n').filter((l) => / TABLE DATA /.test(l)).length;
  return { ok: true, entries, tableData };
}

// ---------------------------------------------------------------------------
// main
// ---------------------------------------------------------------------------

opts = parseArgs(process.argv.slice(2));
const RUN_TS = ts();

if (!opts.source && !opts.fromDump) die('need SOURCE_DATABASE_URL / --source <url>, or --from-dump <dir>');
if (!opts.target && !opts.dumpOnly) die('need TARGET_DATABASE_URL / --target <url>, or use --dump-only');
if (opts.dumpOnly && opts.fromDump) die('--dump-only and --from-dump cannot be combined');
if (opts.fromDump && !existsSync(path.join(opts.fromDump, 'toc.dat'))) die(`--from-dump: ${opts.fromDump} is not a directory-format pg_dump (no toc.dat)`);

const src = opts.source ? parseDbUrl(opts.source, 'source') : null;
const tgt = opts.target ? parseDbUrl(opts.target, 'target') : null;
if (src && tgt && new URL(src.url).host === new URL(tgt.url).host && src.db === tgt.db) die('source and target are the same database');

mkdirSync(opts.workDir, { recursive: true });
const runDir = path.join(opts.workDir, RUN_TS);
if (!opts.dryRun) { acquireLock(opts.workDir); mkdirSync(runDir, { recursive: true }); LOG_FILE = path.join(runDir, 'db-sync.log'); }

log(C.bold('\ndb-sync — PostgreSQL database sync'));
log(C.dim(`run id ${RUN_TS}   retries ${opts.retries} (delay ${opts.retryDelay}s, doubling)   verify ${opts.verify}`));
if (src) log(`  source : ${redact(src.url)}`);
if (opts.fromDump) log(`  dump   : ${opts.fromDump}`);
if (tgt) log(`  target : ${redact(tgt.url)}`);

// --- locate tools (bootstrap with any version, then re-pick with the right minimum) -------------
step('Locating PostgreSQL client tools');
TOOLS = findPgTools(0);

// --- preflight ---------------------------------------------------------------------------------
step('Preflight checks');
let srcInfo = null; let tgtInfo = null; let tgtExists = true; let maintUrl = null; let tgtServerInfo = null;

if (src) { await probe(src.url, 'source'); srcInfo = await dbInfo(src.url); }
if (tgt) {
  maintUrl = withDb(tgt.url, opts.maintDb);
  const r = await psql(tgt.url, 'select 1', { allowFail: true });
  if (r.code === 0) {
    tgtInfo = await dbInfo(tgt.url);
  } else if (/does not exist/.test(r.stderr)) {
    tgtExists = false;
  } else die(`cannot connect to target ${redact(tgt.url)}\n${r.stderr.trim()}`);
  await probe(maintUrl, `target maintenance db "${opts.maintDb}" (needed for CREATE/RENAME DATABASE; change with --maint-db)`);
  tgtServerInfo = tgtInfo ?? await dbInfo(maintUrl);
}

// pg_dump must be >= source server; ideally also >= target server so pg_restore knows its syntax
TOOLS = findPgTools(srcInfo?.major ?? 0, Math.max(srcInfo?.major ?? 0, tgtServerInfo?.major ?? 0));
ok(`using ${TOOLS.text} from ${TOOLS.dir}`);

if (srcInfo) {
  ok(`source: PostgreSQL ${srcInfo.versionText}, db ${qi(src.db)} = ${human(srcInfo.size)}, ${srcInfo.tables} tables, ~${fmtNum(srcInfo.approxRows)} rows, user ${srcInfo.user}` +
    (srcInfo.exts.length ? `, extensions: ${srcInfo.exts.map((e) => e.name).join(', ')}` : ''));
}
if (tgt) {
  if (tgtExists) ok(`target: PostgreSQL ${tgtInfo.versionText}, db ${qi(tgt.db)} = ${human(tgtInfo.size)}, ${tgtInfo.tables} tables, ~${fmtNum(tgtInfo.approxRows)} rows, user ${tgtInfo.user}`);
  else ok(`target: PostgreSQL ${tgtServerInfo.versionText}, db ${qi(tgt.db)} does not exist yet (will be created)`);
}

// jobs capped by free connection slots on both servers (pg_dump/pg_restore open one per worker + 1)
{
  const slots = [srcInfo?.freeConnections, tgtServerInfo?.freeConnections].filter((x) => x != null);
  const cap = Math.max(1, Math.min(...slots) - 1);
  if (Number.isFinite(cap) && opts.jobs > cap) { warn(`reducing jobs ${opts.jobs} → ${cap} (free connection slots on the servers)`); opts.jobs = cap; }
}

// version sanity
if (srcInfo && tgtServerInfo && tgtServerInfo.major < srcInfo.major) {
  await gate(`target server (${tgtServerInfo.major}) is OLDER than source (${srcInfo.major}); restore may fail on newer syntax`);
}

// extensions available on target?
if (srcInfo && tgt) {
  const avail = new Set((await psqlRows(maintUrl, 'select name from pg_available_extensions')).map((r) => r[0]));
  const missing = srcInfo.exts.filter((e) => !avail.has(e.name) && e.name !== 'plpgsql');
  if (missing.length) await gate(`target server lacks extension(s) used by the source: ${missing.map((e) => e.name).join(', ')} — tables using them will fail to restore`);
}

// direction guard: the target must not shrink
if (srcInfo && tgtExists && tgtInfo.tables > 0 && !opts.allowShrink) {
  const problems = [];
  if (tgtInfo.tables > srcInfo.tables) problems.push(`target has MORE tables (${tgtInfo.tables}) than source (${srcInfo.tables})`);
  if (tgtInfo.approxRows > srcInfo.approxRows * 1.02 + 1000) problems.push(`target has MORE rows (~${fmtNum(tgtInfo.approxRows)}) than source (~${fmtNum(srcInfo.approxRows)})`);
  if (problems.length) {
    await gate(`${problems.join('; ')}.\n  The target would LOSE data. Are source and target the right way round?\n  Pass --allow-shrink (ALLOW_SHRINK=true) if this is intended.`);
  }
}

// privileges for the swap strategy
let strategy = opts.inPlace ? 'in-place' : 'swap';
if (tgt && strategy === 'swap') {
  const canCreate = tgtServerInfo.superuser || tgtServerInfo.createdb;
  let ownsTarget = true;
  if (tgtExists) {
    ownsTarget = tgtServerInfo.superuser || (await psqlOne(maintUrl,
      `select (pg_get_userbyid(datdba) = current_user)::text from pg_database where datname = ${ql(tgt.db)}`)) === 'true';
  }
  if (!canCreate || !ownsTarget) {
    die(`role "${tgtServerInfo.user}" cannot ${!canCreate ? 'CREATE DATABASE' : `rename ${qi(tgt.db)} (not its owner)`} on the target server.\n` +
      `  The safe swap strategy needs that. Either use a superuser/owner URL for --target,\n` +
      `  or pass --in-place (STRATEGY=in-place) to restore directly into the target (backed up first, but not atomic).`);
  }
}

// disk space
try {
  const st = await fs.statfs(opts.workDir);
  const free = Number(st.bavail) * Number(st.bsize);
  let need = 0;
  if (src && !opts.fromDump) need += srcInfo.size;                       // compressed dump is usually smaller
  if (tgt && tgtExists && opts.targetBackup) need += tgtInfo.size;
  log(`  disk: ${human(free)} free in ${opts.workDir}; dumps may need up to ~${human(need)}`);
  if (need > free) await gate(`possibly not enough free disk space for the dump(s) (${human(need)} > ${human(free)})`);
} catch { /* statfs unsupported: skip */ }

// --- plan --------------------------------------------------------------------------------------
const stagingDb = tgt ? `${tgt.db}_sync_${RUN_TS}` : null;
const oldDb = tgt ? `${tgt.db}_old_${RUN_TS}` : null;
const dumpDir = opts.fromDump || path.join(runDir, 'source-dump');
const backupDir = path.join(runDir, 'target-backup');
const willBackup = Boolean(tgt && tgtExists && opts.targetBackup && tgtInfo.tables > 0 && !opts.dumpOnly);

step('Plan');
let n = 1;
if (willBackup) log(`  ${n++}. back up target ${qi(tgt.db)} → ${backupDir}`);
else if (tgt && tgtExists && !opts.targetBackup) warn(`  target backup SKIPPED (--no-target-backup)`);
if (!opts.fromDump) log(`  ${n++}. dump source ${qi(src.db)} → ${dumpDir}  (pg_dump -Fd -j ${opts.jobs} -Z ${opts.compression})`);
log(`  ${n++}. check the dump(s) are readable (pg_restore --list)`);
if (opts.dumpOnly) log(`  ${n++}. stop (--dump-only)`);
else if (strategy === 'swap') {
  log(`  ${n++}. create staging db ${qi(stagingDb)} on target server and pg_restore into it (-j ${opts.jobs}${opts.keepOwner ? '' : ', --no-owner --no-privileges'})`);
  if (opts.analyze) log(`  ${n++}. ANALYZE the staging db`);
  log(`  ${n++}. verify ${opts.verify === 'none' ? 'table list only (VERIFY=none)' : `per-table ${opts.verify}`} (staging vs ${src ? 'source' : 'n/a — no source given'})`);
  if (tgtExists) log(`  ${n++}. swap (one transaction, lock_timeout ${opts.lockTimeout}s): disconnect users, rename ${qi(tgt.db)} → ${qi(oldDb)}, rename ${qi(stagingDb)} → ${qi(tgt.db)}`);
  else log(`  ${n++}. rename ${qi(stagingDb)} → ${qi(tgt.db)}`);
  log(`  ${n++}. post-swap check that ${qi(tgt.db)} holds the verified copy`);
  if (tgtExists) log(`  ${n++}. ${!opts.keepOld ? C.yellow(`DROP ${qi(oldDb)} (--drop-old)`) : `keep ${qi(oldDb)} for rollback (drop it yourself later)`}`);
} else {
  warn(`  ${n++}. IN-PLACE: disconnect users and pg_restore --clean --if-exists directly into ${qi(tgt.db)} (not atomic; relies on the backup above)`);
  if (opts.analyze) log(`  ${n++}. ANALYZE the target`);
  log(`  ${n++}. verify per-table ${opts.verify} (target vs source)`);
}
log(`  ${n++}. write summary.json; ${opts.cleanWork ? 'delete' : 'keep'} ${runDir}`);
log(C.dim(`  every step retries up to ${opts.retries}× on failure; Ctrl-C before the swap leaves the target untouched`));

if (opts.dryRun) { log(C.dim('\n--dry-run: nothing executed.')); process.exit(0); }
if (!(await confirm('\nProceed?'))) die('aborted by user');

const t0 = Date.now();
const summary = { run: RUN_TS, strategy, source: src ? redact(src.url) : null, target: tgt ? redact(tgt.url) : null, steps: {} };
const saveSummary = async () => { try { await fs.writeFile(path.join(runDir, 'summary.json'), JSON.stringify(summary, null, 2)); } catch { /* ignore */ } };

/** pg_dump a database into dir (directory format), retrying from scratch on failure. */
async function dumpDatabase(label, url, dir, sizeHint) {
  const res = await withRetry(`${label} dump`, async () => {
    await fs.rm(dir, { recursive: true, force: true });
    const r = await runLong(TOOLS.pg_dump,
      ['--format=directory', `--jobs=${opts.jobs}`, `--compress=${opts.compression}`, '--no-sync', `--file=${dir}`, '--dbname', url],
      { progress: async () => `${label} ${human(await dirSize(dir))} of ~${human(sizeHint)}` });
    if (aborting) die('aborted');
    if (r.code !== 0) return { ok: false, transient: true, reason: `pg_dump exit ${r.code}: ${r.tail.split('\n').filter(Boolean).pop() ?? ''}` };
    const chk = await dumpReadable(dir);
    if (!chk.ok) return { ok: false, transient: true, reason: `dump not readable: ${chk.reason}` };
    return { ok: true, seconds: r.seconds, bytes: await dirSize(dir), ...chk };
  }, { always: true });
  if (!res.ok) die(`${label} dump failed after ${opts.retries} attempts: ${res.reason}\n  Log: ${LOG_FILE}\n  The target database was not changed.`);
  ok(`${label} dump done in ${res.seconds}s → ${dir} (${human(res.bytes)}, ${res.tableData} tables with data, ${res.entries} objects)`);
  return res;
}

// --- 1. backup target --------------------------------------------------------------------------
if (willBackup) {
  step(`Backing up target ${qi(tgt.db)} (${human(tgtInfo.size)})`);
  summary.steps.targetBackup = await dumpDatabase('target backup', tgt.url, backupDir, tgtInfo.size);
  await saveSummary();
}

// --- 2. dump source ----------------------------------------------------------------------------
if (!opts.fromDump) {
  step(`Dumping source ${qi(src.db)} (${human(srcInfo.size)})`);
  summary.steps.sourceDump = await dumpDatabase('source', src.url, dumpDir, srcInfo.size);
  await saveSummary();
  if (opts.dumpOnly) {
    log(`\nRestore later with:\n  node ${path.basename(process.argv[1])} --target <url> --from-dump ${dumpDir}`);
    releaseLock(); process.exit(0);
  }
} else {
  step('Checking the dump');
  const chk = await dumpReadable(dumpDir);
  if (!chk.ok) die(`dump at ${dumpDir} is not readable: ${chk.reason}`);
  ok(`dump readable: ${chk.tableData} tables with data, ${chk.entries} objects`);
  summary.steps.sourceDump = { fromDump: dumpDir, ...chk };
}

// --- 3. restore --------------------------------------------------------------------------------
const restoreArgs = ['--format=directory', `--jobs=${opts.jobs}`];
if (!opts.keepOwner) restoreArgs.push('--no-owner', '--no-privileges');
// Messages that do not affect data: extension comments need superuser; "unrecognized configuration
// parameter" is a newer pg_dump emitting a SET an older server does not know; --clean skips.
const IGNORABLE = [/COMMENT ON EXTENSION/i, /must be owner of extension/i, /pg_restore: warning:/i,
  /does not exist, skipping/i, /unrecognized configuration parameter/i];

async function createDb(name) {
  const tmpl = srcInfo ?? tgtInfo;
  if (tmpl) {
    const r = await psql(maintUrl, `create database ${qi(name)} template template0 encoding ${ql(tmpl.encoding)} lc_collate ${ql(tmpl.collate)} lc_ctype ${ql(tmpl.ctype)}`, { allowFail: true });
    if (r.code === 0) return;
    warn(`could not create with source locale (${tmpl.collate}); falling back to server defaults\n  ${r.stderr.trim().split('\n')[0]}`);
  }
  await psql(maintUrl, `create database ${qi(name)} template template0`);
}
async function dropDbIfExists(name) {
  await psql(maintUrl, `select pg_terminate_backend(pid) from pg_stat_activity where datname = ${ql(name)} and pid <> pg_backend_pid()`, { allowFail: true });
  await psql(maintUrl, `drop database if exists ${qi(name)}`, { allowFail: true });
}

let restoreTargetUrl;
if (strategy === 'swap') {
  restoreTargetUrl = withDb(tgt.url, stagingDb);
} else {
  step(`Preparing in-place restore into ${qi(tgt.db)}`);
  if (!tgtExists) { await createDb(tgt.db); ok(`created ${qi(tgt.db)}`); }
  restoreArgs.push('--clean', '--if-exists');
  restoreTargetUrl = tgt.url;
}

step(`Restoring dump into ${qi(strategy === 'swap' ? stagingDb : tgt.db)} (${opts.jobs} jobs)`);
let restoreErrors = []; let restoreIgnored = 0;
const restoreRes = await withRetry('restore', async (attempt) => {
  restoreErrors = []; restoreIgnored = 0;
  if (strategy === 'swap') {
    if (attempt > 1) await dropDbIfExists(stagingDb);
    await createDb(stagingDb);
    log(`  created ${qi(stagingDb)}`);
  } else {
    const k = await psqlOne(maintUrl, `select count(pg_terminate_backend(pid)) from pg_stat_activity where datname = ${ql(tgt.db)} and pid <> pg_backend_pid()`);
    log(`  disconnected ${k} session(s) from ${qi(tgt.db)}`);
  }
  const r = await runLong(TOOLS.pg_restore, [...restoreArgs, '--dbname', restoreTargetUrl, dumpDir], {
    progress: async () => `restored ${human(Number((await psql(restoreTargetUrl, 'select pg_database_size(current_database())', { allowFail: true })).stdout.trim() || 0))} of ~${human(srcInfo?.size)}`,
    onLine: (line) => {
      if (!/^pg_restore: (error|warning)/.test(line)) return;
      if (IGNORABLE.some((re) => re.test(line))) { restoreIgnored++; return; }
      if (/^pg_restore: error/.test(line)) restoreErrors.push(line);
    },
  });
  if (aborting) die('aborted');
  const transient = r.signal != null || restoreErrors.some((l) => TRANSIENT_RE.test(l)) || (r.code !== 0 && restoreErrors.length === 0);
  if (r.code !== 0 && transient) return { ok: false, transient: true, reason: `pg_restore exit ${r.code}${r.signal ? ` (${r.signal})` : ''}: ${restoreErrors[0] ?? r.tail.split('\n').filter(Boolean).pop() ?? 'connection problem'}` };
  return { ok: true, code: r.code, seconds: r.seconds, errors: restoreErrors.length, ignored: restoreIgnored };
});
if (!restoreRes.ok) {
  die(`restore failed after ${opts.retries} attempts: ${restoreRes.reason}\n  Log: ${LOG_FILE}\n` +
    (strategy === 'swap' ? `  Target ${qi(tgt.db)} is untouched. Staging db ${qi(stagingDb)} is left for inspection.` : `  Restore the target backup from ${backupDir} if the target is now incomplete.`));
}
summary.steps.restore = restoreRes; await saveSummary();
log(`  pg_restore exit ${restoreRes.code} after ${restoreRes.seconds}s; ${restoreErrors.length} real error(s), ${restoreIgnored} ignorable message(s)`);
if (restoreErrors.length) {
  log(C.red(restoreErrors.slice(0, 15).map((l) => `  ${l}`).join('\n')));
  if (restoreErrors.length > 15) log(C.dim(`  … ${restoreErrors.length - 15} more in ${LOG_FILE}`));
  if (strategy === 'swap') await gate(`restore into staging reported errors; staging db ${qi(stagingDb)} is left for inspection, target ${qi(tgt.db)} is untouched so far`);
  else await gate(`in-place restore reported errors; you can restore the backup from ${backupDir}`);
} else ok('restore completed without errors');

// --- 4. analyze --------------------------------------------------------------------------------
if (opts.analyze) {
  step('Running ANALYZE on the new copy');
  const t = Date.now();
  const r = await psql(restoreTargetUrl, 'analyze', { allowFail: true, settings: ['statement_timeout = 0'] });
  if (r.code === 0) ok(`ANALYZE done in ${elapsed(t)}`); else warn(`ANALYZE failed (${r.stderr.trim().split('\n')[0]}); continuing — only affects query planning`);
}

// --- 5. verify ---------------------------------------------------------------------------------
step(opts.verify === 'none' ? 'Verifying table list' : `Verifying per-table ${opts.verify}`);
let newStats;
{
  const copyTables = await userTables(restoreTargetUrl);
  const mode = opts.verify === 'none' ? 'counts' : opts.verify;
  newStats = await tableStats(restoreTargetUrl, copyTables, opts.verify === 'none' ? 'none' : mode).catch(async () => tableStats(restoreTargetUrl, copyTables, 'counts'));
  const totalRows = [...newStats.values()].reduce((x, y) => x + y.count, 0);
  summary.steps.verify = { mode: opts.verify, tables: newStats.size, rows: totalRows };
  log(`  new copy: ${newStats.size} tables, ${fmtNum(totalRows)} rows`);

  if (src) {
    const srcTables = await userTables(src.url);
    const missing = srcTables.map(([s, t]) => `${s}.${t}`).filter((k) => !newStats.has(k));
    if (missing.length) {
      summary.steps.verify.missingTables = missing;
      die(`${missing.length} table(s) from the source are MISSING in the copy: ${missing.slice(0, 10).join(', ')}${missing.length > 10 ? ' …' : ''}\n` +
        `  Not swapping. Target ${qi(tgt.db)} is untouched; staging ${qi(stagingDb ?? '')} left for inspection. Log: ${LOG_FILE}`);
    }
    if (opts.verify !== 'none') {
      const srcStats = await tableStats(src.url, srcTables, mode);
      const diffs = [];
      for (const [k, s] of srcStats) {
        const d = newStats.get(k);
        if (!d) continue;
        if (s.count !== d.count) diffs.push(`${k}: source ${fmtNum(s.count)} rows vs copy ${fmtNum(d.count)}`);
        else if (mode === 'checksum' && s.hash !== d.hash) diffs.push(`${k}: same row count but different checksum`);
      }
      summary.steps.verify.differences = diffs;
      if (diffs.length) {
        for (const d of diffs.slice(0, 20)) log(`  ${C.yellow(d)}`);
        if (diffs.length > 20) log(C.dim(`  … ${diffs.length - 20} more`));
        await gate(`${diffs.length} table(s) differ between source and copy (expected only if the source was being written to during the dump)`);
      } else ok(`all ${srcStats.size} tables match the source (${mode})`);
    } else ok('all source tables are present in the copy (VERIFY=none: counts not compared)');
  } else ok('no source given, so no comparison; table list and row totals recorded');

  // never let the target shrink compared to what it holds right now
  if (strategy === 'swap' && tgtExists && tgtInfo.tables > 0 && !opts.allowShrink) {
    const curTables = await userTables(tgt.url);
    const cur = await tableStats(tgt.url, curTables, 'counts');
    const lostTables = [...cur.keys()].filter((k) => !newStats.has(k));
    const curRows = [...cur.values()].reduce((x, y) => x + y.count, 0);
    if (lostTables.length) await gate(`the current target has ${lostTables.length} table(s) the new copy lacks: ${lostTables.slice(0, 10).join(', ')} — they would disappear from ${qi(tgt.db)} (still kept in ${qi(oldDb)})`);
    if (totalRows < curRows) await gate(`the new copy has FEWER rows (${fmtNum(totalRows)}) than the current target (${fmtNum(curRows)}) — the old data stays in ${qi(oldDb)}, but confirm this is intended`);
  }
  await saveSummary();
}

// --- 6. swap -----------------------------------------------------------------------------------
if (strategy === 'swap') {
  step(tgtExists ? `Swapping ${qi(stagingDb)} into place of ${qi(tgt.db)}` : `Renaming ${qi(stagingDb)} → ${qi(tgt.db)}`);
  const swap = await withRetry('swap', async () => {
    const sql = tgtExists
      ? `alter database ${qi(tgt.db)} with allow_connections false;
         select pg_terminate_backend(pid) from pg_stat_activity where datname = ${ql(tgt.db)} and pid <> pg_backend_pid();
         begin;
         alter database ${qi(tgt.db)} rename to ${qi(oldDb)};
         alter database ${qi(stagingDb)} rename to ${qi(tgt.db)};
         commit;`
      : `alter database ${qi(stagingDb)} rename to ${qi(tgt.db)};`;
    const r = await psql(maintUrl, sql, { allowFail: true, settings: [`lock_timeout = '${opts.lockTimeout}s'`] });
    if (r.code === 0) return { ok: true };
    return { ok: false, transient: true, reason: r.stderr.trim().split('\n')[0] };
  }, { always: true });
  if (!swap.ok) {
    if (tgtExists) await psql(maintUrl, `alter database ${qi(tgt.db)} with allow_connections true`, { allowFail: true });
    die(`swap failed after ${opts.retries} attempts:\n  ${swap.reason}\n  Target ${qi(tgt.db)} is unchanged and accepting connections again. The verified copy is still in ${qi(stagingDb)}.`);
  }
  swapDone = true;
  summary.steps.swap = { oldDb: tgtExists ? oldDb : null };
  ok(tgtExists ? `${qi(tgt.db)} now holds the synced data; previous data kept as ${qi(oldDb)} (connections disabled)` : `${qi(tgt.db)} created`);

  // post-swap check: the db now called <target> must be the copy we verified
  step('Post-swap check');
  const after = await tableStats(tgt.url, await userTables(tgt.url), 'counts');
  const afterRows = [...after.values()].reduce((x, y) => x + y.count, 0);
  const expectRows = [...newStats.values()].reduce((x, y) => x + y.count, 0);
  if (after.size !== newStats.size || afterRows !== expectRows) {
    die(`post-swap check FAILED: ${qi(tgt.db)} has ${after.size} tables / ${fmtNum(afterRows)} rows, expected ${newStats.size} / ${fmtNum(expectRows)}.\n` +
      `  Roll back with:\n    alter database ${qi(tgt.db)} rename to ${qi(`${tgt.db}_bad_${RUN_TS}`)};\n    alter database ${qi(oldDb)} rename to ${qi(tgt.db)};\n    alter database ${qi(tgt.db)} with allow_connections true;`);
  }
  ok(`${qi(tgt.db)} holds ${after.size} tables and ${fmtNum(afterRows)} rows, as verified`);

  if (tgtExists && !opts.keepOld) {
    await psql(maintUrl, `drop database ${qi(oldDb)}`);
    ok(`dropped ${qi(oldDb)} (--drop-old)`);
    summary.steps.swap.oldDb = null;
  }
}

// --- 7. housekeeping ---------------------------------------------------------------------------
summary.seconds = Math.round((Date.now() - t0) / 1000);
summary.ok = true;
await saveSummary();
if (opts.cleanWork) {
  await fs.rm(runDir, { recursive: true, force: true });
  ok(`removed ${runDir}`);
}

log(`\n${C.bold(C.green('Sync complete'))} in ${elapsed(t0)}.`);
if (strategy === 'swap' && tgtExists && opts.keepOld) {
  log(`\nOld database kept as ${qi(oldDb)}. When you are sure the new data is good, free the space with:\n` +
    C.dim(`  ${TOOLS.psql} "${redact(maintUrl)}" -c 'drop database ${qi(oldDb)}'`));
  log(`\nTo ROLL BACK:\n` + C.dim(
    `  alter database ${qi(tgt.db)} rename to ${qi(`${tgt.db}_bad_${RUN_TS}`)};\n` +
    `  alter database ${qi(oldDb)} rename to ${qi(tgt.db)};\n` +
    `  alter database ${qi(tgt.db)} with allow_connections true;`));
}
if (!opts.cleanWork) log(`\nDump/backup/log/summary kept in ${runDir}`);
if (willBackup && !opts.cleanWork) {
  log(C.dim(`Restore the pre-sync target backup if ever needed:\n  ${TOOLS.pg_restore} -j ${opts.jobs} --clean --if-exists --no-owner --dbname <url> ${backupDir}`));
}
releaseLock();
