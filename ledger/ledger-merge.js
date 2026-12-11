'use strict';

const fs = require('node:fs');
const path = require('node:path');
const Database = require('../lib');

const SCHEMA_SQL = fs.readFileSync(path.join(__dirname, 'schema.sql'), 'utf8');

// 单事务行数：20 万行 / 每块约 2000 行 ≈ 100 个短事务，
// 单块持有写锁与阻塞事件循环的时间被压在几十毫秒以内。
const DEFAULT_CHUNK_SIZE = 2000;

// 字段级并账 UPSERT：
//   1. 新流水直接插入；
//   2. 同版本（重送）天然幂等，值不变即不产生脏页；
//   3. 上游新版本只在“该字段没有本地对账覆盖”时生效；
//      有覆盖的 37 条保留本地值，且用 upstream_ver 记录“已知晓该版本”。
const MERGE_SQL = `
INSERT INTO ledger_entry (id, amount, upstream_ver, updated_at)
VALUES (@id, @amount, @upstream_ver, @updated_at)
ON CONFLICT(id) DO UPDATE SET
  amount = CASE
    WHEN ledger_entry.upstream_ver >= excluded.upstream_ver THEN ledger_entry.amount
    WHEN EXISTS (
      SELECT 1 FROM ledger_field_override o
      WHERE o.entry_id = excluded.id AND o.field_name = 'amount'
    ) THEN ledger_entry.amount
    ELSE excluded.amount
  END,
  upstream_ver = CASE
    WHEN ledger_entry.upstream_ver >= excluded.upstream_ver
      THEN ledger_entry.upstream_ver
    ELSE excluded.upstream_ver
  END,
  updated_at = CASE
    WHEN ledger_entry.upstream_ver >= excluded.upstream_ver
      THEN ledger_entry.updated_at
    ELSE excluded.updated_at
  END
`;

const BATCH_INSERT_SQL = `
INSERT INTO ledger_batch (batch_id, row_count, applied_at)
VALUES (?, ?, ?)
ON CONFLICT(batch_id) DO NOTHING
`;

const BATCH_EXISTS_SQL = `SELECT 1 FROM ledger_batch WHERE batch_id = ?`;

const OVERRIDE_SQL = `
INSERT INTO ledger_field_override (entry_id, field_name, local_value, reason, created_at)
VALUES (?, 'amount', ?, ?, ?)
ON CONFLICT(entry_id, field_name) DO UPDATE SET
  local_value = excluded.local_value,
  reason = excluded.reason,
  created_at = excluded.created_at
`;

function setImmediateAsync() {
  return new Promise((resolve) => setImmediate(resolve));
}

class LedgerBook {
  constructor(filename) {
    this.db = new Database(filename);
    this.db.pragma('journal_mode = WAL');
    this.db.pragma('page_size = 4096');
    this.db.pragma('synchronous = NORMAL');
    this.db.pragma('temp_store = MEMORY');
    this.db.pragma('cache_size = -65536');
    this.db.pragma('wal_autocheckpoint = 1000');
    this.db.pragma('mmap_size = 268435456');
    this.db.exec(SCHEMA_SQL);
    this._mergeStmt = this.db.prepare(MERGE_SQL);
    this._batchInsert = this.db.prepare(BATCH_INSERT_SQL);
    this._batchExists = this.db.prepare(BATCH_EXISTS_SQL);
    this._overrideStmt = this.db.prepare(OVERRIDE_SQL);
  }

  close() {
    this.db.close();
  }

  // 对账人员手工调整一条流水：主表改本地值，同时落字段级覆盖标记。
  adjustEntry(entryId, localAmount, reason, now = Date.now()) {
    const apply = this.db.transaction((id, amount, note, ts) => {
      this._overrideStmt.run(id, amount, note, ts);
      this.db
        .prepare(
          `UPDATE ledger_entry SET amount = ?, updated_at = ? WHERE id = ?`
        )
        .run(amount, ts, id);
    });
    apply(entryId, localAmount, reason, now);
  }

  // 解除本地覆盖（如对账结论被推翻），后续上游新版本可重新流入。
  clearOverride(entryId) {
    this.db.transaction((id) => {
      this.db
        .prepare(`DELETE FROM ledger_field_override WHERE entry_id = ?`)
        .run(id);
      // 版本水位归零：已收到但曾被覆盖挡住的上游版本可以重新应用。
      this.db
        .prepare(
          `UPDATE ledger_entry SET upstream_ver = 0 WHERE id = ?`
        )
        .run(id);
    })(entryId);
  }

  // 批量并账。rows: [{ id, amount, upstream_ver, updated_at }]
  // 块间让出事件循环，报表页的读取请求可以穿插执行，不再整块定住。
  async mergeBatch(rows, batchId, options = {}) {
    const chunkSize = options.chunkSize ?? DEFAULT_CHUNK_SIZE;
    const now = Date.now();
    if (batchId && this._batchExists.get(batchId)) {
      return { skipped: true, chunks: 0, rows: rows.length };
    }

    let chunks = 0;
    const mergeChunk = this.db.transaction((slice) => {
      for (const row of slice) this._mergeStmt.run(row);
      chunks += 1;
    });

    for (let start = 0; start < rows.length; start += chunkSize) {
      const slice = rows.slice(start, start + chunkSize);
      mergeChunk(slice);
      if (start + chunkSize < rows.length) await setImmediateAsync();
    }

    if (batchId) this._batchInsert.run(batchId, rows.length, now);
    return { skipped: false, chunks, rows: rows.length };
  }

  // 同步版本（压测纯 SQL 吞吐时使用，不让出事件循环）。
  mergeBatchSync(rows, batchId, chunkSize = DEFAULT_CHUNK_SIZE) {
    const now = Date.now();
    if (batchId && this._batchExists.get(batchId)) {
      return { skipped: true, chunks: 0, rows: rows.length };
    }
    let chunks = 0;
    const mergeChunk = this.db.transaction((slice) => {
      for (const row of slice) this._mergeStmt.run(row);
      chunks += 1;
    });
    for (let start = 0; start < rows.length; start += chunkSize) {
      mergeChunk(rows.slice(start, start + chunkSize));
    }
    if (batchId) this._batchInsert.run(batchId, rows.length, now);
    return { skipped: false, chunks, rows: rows.length };
  }

  getEntry(id) {
    return this.db.prepare(`SELECT * FROM ledger_entry WHERE id = ?`).get(id);
  }

  sumAmount() {
    return this.db
      .prepare(`SELECT COALESCE(SUM(amount), 0) AS total FROM ledger_entry`)
      .get().total;
  }

  count() {
    return this.db.prepare(`SELECT COUNT(*) AS n FROM ledger_entry`).get().n;
  }

  // 合并 WAL 到主库文件，回收 -wal 空间；在并账窗口外调用。
  checkpoint(mode = 'TRUNCATE') {
    return this.db.pragma(`wal_checkpoint(${mode})`);
  }
}

module.exports = { LedgerBook, DEFAULT_CHUNK_SIZE };
