'use strict';

const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { expect } = require('chai');
const { LedgerBook } = require('../ledger/ledger-merge');

const TMP_DIR = path.join(os.tmpdir(), 'ledger-merge-test');

function tmpFile(name) {
  fs.mkdirSync(TMP_DIR, { recursive: true });
  const file = path.join(TMP_DIR, `${Date.now()}-${name}.db`);
  for (const suffix of ['', '-wal', '-shm']) {
    fs.rmSync(file + suffix, { force: true });
  }
  return file;
}

function makeRows(count, version = 1) {
  const rows = [];
  for (let id = 1; id <= count; id += 1) {
    rows.push({
      id,
      amount: id * 100,
      upstream_ver: version,
      updated_at: 1_700_000_000_000,
    });
  }
  return rows;
}

describe('ledger merge reconciliation', () => {
  let file;
  let book;

  beforeEach(() => {
    file = tmpFile('recon');
    book = new LedgerBook(file);
  });

  afterEach(() => {
    book.close();
    for (const suffix of ['', '-wal', '-shm']) {
      fs.rmSync(file + suffix, { force: true });
    }
  });

  it('keeps the 37 manual fixes while accepting the 12 upstream corrections', async () => {
    const rows = makeRows(200_000);
    const expectedTotalAfterLoad = rows.reduce((sum, row) => sum + row.amount, 0);

    await book.mergeBatch(rows, 'batch-1');
    expect(book.count()).to.equal(200_000);
    expect(book.sumAmount()).to.equal(expectedTotalAfterLoad);

    // 对账人员手工调整 37 条，每条 +1 元（100 分）。
    const adjustedIds = Array.from({ length: 37 }, (_, index) => index + 1);
    for (const id of adjustedIds) {
      book.adjustEntry(id, id * 100 + 100, 'reconciliation fix');
    }
    const totalAfterManual = expectedTotalAfterLoad + adjustedIds.length * 100;
    expect(book.sumAmount()).to.equal(totalAfterManual);

    // 上游重发整批（旧版本）：不得顶回手工值，也不得重复计数。
    const replay = await book.mergeBatch(rows, 'batch-1');
    expect(replay.skipped).to.equal(true);
    expect(book.count()).to.equal(200_000);
    expect(book.sumAmount()).to.equal(totalAfterManual);

    // 即使绕过批次水位强制重放，字段级覆盖仍要护住这 37 条。
    book.db.prepare(`DELETE FROM ledger_batch WHERE batch_id = 'batch-1'`).run();
    await book.mergeBatch(rows, 'batch-1');
    for (const id of adjustedIds) {
      expect(book.getEntry(id).amount).to.equal(id * 100 + 100);
    }
    expect(book.sumAmount()).to.equal(totalAfterManual);

    // 上游改过的 12 条以新版本送达；与 37 条有 5 条重叠。
    const correctedIds = Array.from({ length: 12 }, (_, index) => index + 33);
    const corrections = correctedIds.map((id) => ({
      id,
      amount: id * 100 + 500,
      upstream_ver: 2,
      updated_at: 1_700_000_001_000,
    }));
    await book.mergeBatch(corrections, 'batch-2');

    const overlap = new Set(adjustedIds.filter((id) => correctedIds.includes(id)));
    for (const row of corrections) {
      const entry = book.getEntry(row.id);
      expect(entry.upstream_ver).to.equal(2);
      if (overlap.has(row.id)) {
        // 重叠行：本地手工值保留。
        expect(entry.amount).to.equal(row.id * 100 + 100);
      } else {
        // 非重叠行：上游新值进入。
        expect(entry.amount).to.equal(row.amount);
      }
    }

    // 37 与 12 两边同时在册，合计一分不差。
    let expectedFinal = totalAfterManual;
    for (const id of correctedIds) {
      if (!overlap.has(id)) expectedFinal += 500;
    }
    expect(book.sumAmount()).to.equal(expectedFinal);
    expect(book.count()).to.equal(200_000);

    // 任何批次重放都保持同一总额。
    await book.mergeBatch(rows, 'batch-1');
    await book.mergeBatch(corrections, 'batch-2');
    expect(book.sumAmount()).to.equal(expectedFinal);
    expect(book.count()).to.equal(200_000);
  });

  it('never regresses to an older upstream version', async () => {
    await book.mergeBatch(makeRows(10, 2), 'v2');
    await book.mergeBatch(makeRows(10, 1), 'v1');
    for (let id = 1; id <= 10; id += 1) {
      expect(book.getEntry(id).upstream_ver).to.equal(2);
      expect(book.getEntry(id).amount).to.equal(id * 100);
    }
  });

  it('lets upstream values flow again after the override is cleared', async () => {
    await book.mergeBatch(makeRows(1, 1), 'b1');
    book.adjustEntry(1, 999, 'temp fix');
    expect(book.getEntry(1).amount).to.equal(999);

    const correction = [
      { id: 1, amount: 777, upstream_ver: 2, updated_at: 1_700_000_001_000 },
    ];
    await book.mergeBatch(correction, 'b2');
    expect(book.getEntry(1).amount).to.equal(999);

    book.clearOverride(1);
    await book.mergeBatch(
      [{ ...correction[0], updated_at: 1_700_000_002_000 }],
      'b3'
    );
    expect(book.getEntry(1).amount).to.equal(777);
  });
});
