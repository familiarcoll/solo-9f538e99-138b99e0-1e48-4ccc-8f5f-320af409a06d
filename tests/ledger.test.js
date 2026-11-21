// Run with: node tests/ledger.test.js
const assert = require("assert");
const Ledger = require("../web/ledger.js");

// Newer (clone-b, v5) reply arrives before the older (clone-a, v4) reply.
const ledger = Ledger.create();
Ledger.recordOperation(ledger, {
  version: 5, volume_total_bytes: 5000,
  payload_delta_bytes: 512, block_no: 7, clone: "clone-b",
}, { operation: "覆盖", clone: "clone-b", blockNo: 7 });

Ledger.recordOperation(ledger, {
  version: 4, volume_total_bytes: 4488,
  payload_delta_bytes: 512, block_no: 5, clone: "clone-a",
}, { operation: "覆盖", clone: "clone-a", blockNo: 5 });

// Both operations keep their own rows and deltas.
assert.strictEqual(ledger.rows.length, 2);
const byVersion = Object.fromEntries(ledger.rows.map(r => [r.version, r]));
assert.strictEqual(byVersion[4].delta, 512);
assert.strictEqual(byVersion[4].clone, "clone-a");
assert.strictEqual(byVersion[5].delta, 512);
// Rows are ordered newest first.
assert.strictEqual(ledger.rows[0].version, 5);

// The volume total is the newest version, not the last arrival.
assert.strictEqual(ledger.volumeTotal, 5000);
assert.strictEqual(ledger.volumeVersion, 5);

// A stale poll reply cannot roll the total back either.
Ledger.mergeVolume(ledger, { version: 3, volume_total_bytes: 3976 });
assert.strictEqual(ledger.volumeTotal, 5000);
assert.strictEqual(ledger.volumeVersion, 5);

// A newer poll reply advances it.
Ledger.mergeVolume(ledger, { version: 6, volume_total_bytes: 4608 });
assert.strictEqual(ledger.volumeTotal, 4608);
assert.strictEqual(ledger.volumeVersion, 6);

// Discard rows carry the negative delta of that operation only.
Ledger.recordOperation(ledger, {
  version: 7, volume_total_bytes: 4096, payload_delta_bytes: -512,
  block_no: 7, clone: "clone-b",
}, { operation: "丢弃", clone: "clone-b", blockNo: 7 });
assert.strictEqual(ledger.volumeTotal, 4096);
const discard = ledger.rows.find(r => r.version === 7);
assert.strictEqual(discard.delta, -512);
assert.strictEqual(discard.operation, "丢弃");

// Responses without a delta never create a ledger row.
const before = ledger.rows.length;
Ledger.recordOperation(ledger, { version: 8, volume_total_bytes: 1 });
assert.strictEqual(ledger.rows.length, before);

console.log("ledger tests passed");
