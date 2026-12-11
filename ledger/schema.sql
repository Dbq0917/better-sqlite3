-- 本地账册：主表 + 字段级对账审计表 + 批次水位表
-- 主表每行只存“当前生效值”，字段来源由 audit 表判定，整行覆盖不再发生。
PRAGMA journal_mode = WAL;
PRAGMA page_size = 4096;
PRAGMA synchronous = NORMAL;
PRAGMA temp_store = MEMORY;
PRAGMA cache_size = -65536; -- 64 MiB 页缓存，热页不回盘
PRAGMA wal_autocheckpoint = 1000;
PRAGMA mmap_size = 268435456;

CREATE TABLE IF NOT EXISTS ledger_entry (
  id           INTEGER PRIMARY KEY,
  amount       INTEGER NOT NULL,          -- 以“分”存整数，杜绝浮点误差
  upstream_ver INTEGER NOT NULL,          -- 上游记录版本
  updated_at   INTEGER NOT NULL
);

-- 字段级覆盖记录：一行代表“某条流水的某个字段被本地对账改过”。
-- 只要记录还在，重送时该字段就不允许被上游值冲掉。
CREATE TABLE IF NOT EXISTS ledger_field_override (
  entry_id   INTEGER NOT NULL,
  field_name TEXT    NOT NULL CHECK (field_name = 'amount'),
  local_value INTEGER NOT NULL,
  reason     TEXT,
  created_at INTEGER NOT NULL,
  PRIMARY KEY (entry_id, field_name)
) WITHOUT ROWID;

-- 已并入批次水位：重送同一批直接跳过，保证并账幂等。
CREATE TABLE IF NOT EXISTS ledger_batch (
  batch_id   TEXT PRIMARY KEY,
  row_count  INTEGER NOT NULL,
  applied_at INTEGER NOT NULL
) WITHOUT ROWID;

CREATE INDEX IF NOT EXISTS idx_override_entry ON ledger_field_override (entry_id);
