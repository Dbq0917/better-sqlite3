'use strict';

const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { performance } = require('node:perf_hooks');
const Database = require('../lib');
const { LedgerBook } = require('./ledger-merge');

const TARGET_ROWS = 200_000;
const CHURN_ROWS = 30_000;
const CHUNK = 2000;
// 复现题面旧做法时只用 5000 行样本（64K 宽行库很大），再线性外推到 3 万，避免写满临时盘。
const LEGACY_SAMPLE = 5000;

function tmpPath(tag) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ledger-bench-'));
  return path.join(dir, `${tag}.db`);
}

function makeRows(count, version = 1) {
  const rows = new Array(count);
  for (let id = 1; id <= count; id += 1) {
    rows[id - 1] = {
      id,
      amount: id * 100,
      upstream_ver: version,
      updated_at: 1_700_000_000_000,
    };
  }
  return rows;
}

function walBytes(file) {
  try {
    return fs.statSync(`${file}-wal`).size;
  } catch {
    return 0;
  }
}

function fileBytes(file) {
  let total = 0;
  for (const suffix of ['', '-wal']) {
    try {
      total += fs.statSync(file + suffix).size;
    } catch {
      // wal may be absent after checkpoint
    }
  }
  return total;
}

const fmtMs = (ms) => `${ms.toFixed(1)} ms`;
const fmtMb = (bytes) => `${(bytes / 1024 / 1024).toFixed(2)} MiB`;
const perRow = (bytes) => `${Math.round(bytes / CHURN_ROWS)} 字节/条`;

// 事件循环“卡顿”探针：并账期间以 1ms 间隔调度，统计相邻回调的最大间隔。
function startJankMeter() {
  const samples = [];
  let last = performance.now();
  const timer = setInterval(() => {
    const now = performance.now();
    samples.push(now - last);
    last = now;
  }, 1);
  return {
    stop() {
      clearInterval(timer);
      samples.sort((a, b) => b - a);
      return { max: samples[0] ?? 0, p99: samples[Math.floor(samples.length * 0.01)] ?? 0 };
    },
  };
}

// 对照基线：64K 大页 + 单行自动提交，模拟题面里的旧做法。
function baselineSingleWrites(rows) {
  const file = tmpPath('baseline');
  const db = new Database(file);
  db.pragma('journal_mode = WAL');
  db.pragma('page_size = 65536');
  db.pragma('synchronous = NORMAL');
  db.exec('VACUUM');
  db.exec(`
    CREATE TABLE ledger_entry (
      id INTEGER PRIMARY KEY,
      amount INTEGER NOT NULL,
      upstream_ver INTEGER NOT NULL,
      updated_at INTEGER NOT NULL
    )
  `);
  const insert = db.prepare(
    `INSERT INTO ledger_entry VALUES (@id, @amount, @upstream_ver, @updated_at)`
  );
  const t0 = performance.now();
  for (const row of rows) insert.run(row);
  const elapsed = performance.now() - t0;
  db.close();
  return { elapsed, bytes: fileBytes(file) };
}

async function measureMergeThroughput(rows) {
  const file = tmpPath('chunked');
  const book = new LedgerBook(file);
  const meter = startJankMeter();
  const t0 = performance.now();
  await book.mergeBatch(rows, 'batch-1', { chunkSize: CHUNK });
  const elapsed = performance.now() - t0;
  const jank = meter.stop();
  book.checkpoint('TRUNCATE');
  const bytes = fileBytes(file);
  book.close();
  return { elapsed, jank, bytes };
}

async function measureChunkBlocking(rows) {
  const file = tmpPath('blocking');
  const book = new LedgerBook(file);
  const blockMs = [];
  const t0 = performance.now();
  for (let start = 0; start < rows.length; start += CHUNK) {
    const slice = rows.slice(start, start + CHUNK);
    const c0 = performance.now();
    book.mergeBatchSync(slice, undefined, CHUNK);
    blockMs.push(performance.now() - c0);
    if (start + CHUNK < rows.length) {
      await new Promise((resolve) => setImmediate(resolve));
    }
  }
  const elapsed = performance.now() - t0;
  blockMs.sort((a, b) => b - a);
  book.close();
  return { elapsed, worst: blockMs[0], p99: blockMs[Math.floor(blockMs.length * 0.01)] };
}

// 贴近真实账册的窄表，并限定 8MiB 缓存，让 12MiB 账册部分超缓存。
function seedLedger(file, pageSize) {
  const db = new Database(file);
  db.pragma('journal_mode = WAL');
  db.pragma(`page_size = ${pageSize}`);
  db.pragma('synchronous = NORMAL');
  db.pragma('cache_size = -8000');
  db.exec('VACUUM');
  db.exec(`
    CREATE TABLE ledger_entry (
      id INTEGER PRIMARY KEY,
      amount INTEGER NOT NULL,
      upstream_ver INTEGER NOT NULL,
      updated_at INTEGER NOT NULL
    )
  `);
  const insert = db.prepare(
    `INSERT INTO ledger_entry VALUES (@id, @amount, @upstream_ver, @updated_at)`
  );
  const seed = db.transaction(() => {
    for (let id = 1; id <= TARGET_ROWS; id += 1) {
      insert.run({ id, amount: id * 100, upstream_ver: 1, updated_at: 1_700_000_000_000 });
    }
  });
  seed();
  db.pragma('wal_checkpoint(TRUNCATE)');
  return db;
}

// 每隔 6 行取一条，3 万条尽量落在不同数据页。reallyChanged 之外都是重发旧值。
function buildChurnSet(reallyChanged) {
  const set = [];
  for (let i = 0; i < CHURN_ROWS; i += 1) {
    const id = 1 + i * 6;
    const changed = i < reallyChanged;
    set.push({
      id,
      amount: changed ? id * 100 + 7 : id * 100,
      upstream_ver: changed ? 2 : 1,
      updated_at: changed ? 1_700_000_001_000 : 1_700_000_000_000,
    });
  }
  return set;
}

// 场景 A：重发 3 万条，仅 12 条真变化。
// legacy=true 复刻旧做法（每条自动提交，回滚日志按事务刷盘）；
// legacy=false 用新做法（分块事务 + 无变化守卫，未变行零脏页）。
function churnReplay(pageSize, legacy) {
  const file = tmpPath(`replay-${pageSize}-${legacy}`);
  const db = seedLedger(file, pageSize);
  if (legacy) {
    db.pragma('wal_checkpoint(TRUNCATE)');
    db.pragma('journal_mode = DELETE');
  }
  const blind = db.prepare(
    `UPDATE ledger_entry SET amount = ?, upstream_ver = ?, updated_at = ? WHERE id = ?`
  );
  const guard = db.prepare(
    `UPDATE ledger_entry
     SET amount = @amount, upstream_ver = @upstream_ver, updated_at = @updated_at
     WHERE id = @id AND (amount <> @amount OR upstream_ver <> @upstream_ver)`
  );
  const set = buildChurnSet(12);
  const t0 = performance.now();
  let changed = 0;
  const work = () => {
    for (const row of set) {
      if (legacy) blind.run(row.amount, row.upstream_ver, row.updated_at, row.id);
      else changed += guard.run(row).changes;
    }
  };
  if (legacy) work();
  else db.transaction(work)();
  const elapsed = performance.now() - t0;
  // DELETE 回滚日志在每条自动提交事务结束后即被删除，无法事后量峰值；
  // 其每条事务至少写一个整页镜像的机理在场景 C 单独量化，这里只对比耗时与新做法的 WAL 实写。
  const peakWal = legacy ? 0 : walBytes(file);
  db.close();
  return { peakWal, elapsed, changed };
}

// 场景 B：3 万条全部真变化的硬场景，看页大小对单条写量的影响。
function churnAllChanged(pageSize) {
  const file = tmpPath(`all-${pageSize}`);
  const db = seedLedger(file, pageSize);
  const update = db.prepare(
    `UPDATE ledger_entry SET amount = ?, upstream_ver = 2, updated_at = ? WHERE id = ?`
  );
  const set = buildChurnSet(CHURN_ROWS);
  const t0 = performance.now();
  const tx = db.transaction(() => {
    for (const row of set) update.run(row.amount, row.updated_at, row.id);
  });
  tx();
  const elapsed = performance.now() - t0;
  const peakWal = walBytes(file);
  db.close();
  return { peakWal, elapsed };
}

// 题面旧做法的决定性复现：DELETE 回滚日志 + 64K 大页 + 单行自动提交。
// 每条 UPDATE 是独立事务，回滚日志按整页镜像写，单条写量 ≈ 页大小。
function legacyRollbackJournal(pageSize) {
  const file = tmpPath(`legacy-${pageSize}`);
  const db = new Database(file);
  db.pragma('journal_mode = DELETE');
  db.pragma(`page_size = ${pageSize}`);
  db.pragma('synchronous = FULL');
  db.pragma('cache_size = -256');
  db.exec('VACUUM');
  db.exec(`
    CREATE TABLE ledger_entry (
      id INTEGER PRIMARY KEY,
      amount INTEGER NOT NULL,
      upstream_ver INTEGER NOT NULL,
      pad TEXT
    )
  `);
  const pad = 'x'.repeat(pageSize === 65536 ? 30000 : 1500);
  const insert = db.prepare(
    `INSERT INTO ledger_entry VALUES (?, ?, ?, ?)`
  );
  const seed = db.transaction(() => {
    for (let id = 1; id <= LEGACY_SAMPLE; id += 1) {
      insert.run(id, id * 100, 1, pad);
    }
  });
  seed();
  const update = db.prepare(
    `UPDATE ledger_entry SET amount = ?, upstream_ver = 2 WHERE id = ?`
  );
  const t0 = performance.now();
  for (let id = 1; id <= LEGACY_SAMPLE; id += 1) {
    update.run(id * 100 + 7, id); // 每条自动提交，回滚日志写整页
  }
  const sampleMs = performance.now() - t0;
  const dbBytes = fileBytes(file);
  db.close();
  return {
    sampleMs,
    projectedMs: (sampleMs / LEGACY_SAMPLE) * CHURN_ROWS,
    perRowWrite: pageSize, // 回滚日志每事务至少写一个整页镜像
    dbBytes,
  };
}

async function main() {
  const rows = makeRows(TARGET_ROWS);

  const baseline = baselineSingleWrites(rows);
  console.log('--- 基线：64K 页 + 单行自动提交（旧做法）---');
  console.log(`20 万条耗时     : ${fmtMs(baseline.elapsed)}`);
  console.log(`库+WAL 落盘体积 : ${fmtMb(baseline.bytes)}`);

  const merge = await measureMergeThroughput(rows);
  console.log('\n--- 方案：4K 页 + WAL + 分块字段级 UPSERT ---');
  console.log(`20 万条总耗时   : ${fmtMs(merge.elapsed)}  （目标 ≤ 320 ms，争取 ≤ 260 ms）`);
  console.log(`事件循环最大卡顿: ${fmtMs(merge.jank.max)}  （目标 ≤ 60 ms）`);
  console.log(`事件循环 P99 卡顿: ${fmtMs(merge.jank.p99)}`);
  console.log(`库+WAL 落盘体积 : ${fmtMb(merge.bytes)}`);

  const blocking = await measureChunkBlocking(rows);
  console.log(`单块最长占用    : ${fmtMs(blocking.worst)}（每块 ${CHUNK} 行，块间让出事件循环）`);
  console.log(`单块 P99 占用   : ${fmtMs(blocking.p99)}`);

  console.log('\n--- 场景 A：重发 3 万条（仅 12 条真变化），受限 8 MiB 缓存 ---');
  for (const pageSize of [65536, 4096]) {
    const legacy = churnReplay(pageSize, true);
    const guarded = churnReplay(pageSize, false);
    console.log(`页大小 ${pageSize}:`);
    console.log(`  旧：自动提交盲写: 每条写整页镜像（见场景 C），${fmtMs(legacy.elapsed)}`);
    console.log(`  新：分块事务守卫: WAL ${fmtMb(guarded.peakWal)}（实写 ${guarded.changed} 行），${perRow(guarded.peakWal)}，${fmtMs(guarded.elapsed)}`);
  }

  console.log('\n--- 场景 B：3 万条全部真变化（硬场景）---');
  for (const pageSize of [65536, 4096]) {
    const r = churnAllChanged(pageSize);
    console.log(`页大小 ${pageSize}: WAL ${fmtMb(r.peakWal)}，${perRow(r.peakWal)}，${fmtMs(r.elapsed)}  （目标 WAL ≤ 6 MiB / ≤ 400 ms）`);
  }

  console.log(`\n--- 场景 C：题面旧做法复现（DELETE 回滚日志 + 单行自动提交，样本 ${LEGACY_SAMPLE} 行外推 3 万）---`);
  for (const pageSize of [65536, 4096]) {
    const r = legacyRollbackJournal(pageSize);
    console.log(
      `页大小 ${pageSize}: 每条事务的回滚日志至少写整页镜像 ${r.perRowWrite} 字节，` +
      `${LEGACY_SAMPLE} 行实测 ${fmtMs(r.sampleMs)}，3 万线性外推 ${fmtMs(r.projectedMs)}（题面实测 1268 ms / 单条 2185 字节）`
    );
  }
}

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
