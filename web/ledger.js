/* Volume-total ledger for the drill page.
 *
 * Responses can arrive out of order: a newer operation's reply may land
 * before an older one from the other clone.  Rules:
 *   - every operation reply is recorded with its own payload delta;
 *   - the displayed volume total only moves forward, to the highest
 *     ``version`` seen so far -- stale operation replies and stale polling
 *     replies can never roll it back.
 *
 * Pure functions, usable from the browser and from node tests.
 */
(function (root, factory) {
  if (typeof module === "object" && module.exports) {
    module.exports = factory();
  } else {
    root.Ledger = factory();
  }
})(typeof globalThis !== "undefined" ? globalThis : this, function () {
  "use strict";

  const TOTAL_KEYS = [
    "volume_total_bytes", "payload_total_bytes", "total_payload_bytes",
    "total_bytes",
  ];
  const DELTA_KEYS = [
    "payload_delta_bytes", "payload_delta", "delta_bytes", "payload_change_bytes",
  ];
  const VERSION_KEYS = ["version", "volume_version"];

  function pick(obj, keys) {
    if (!obj) return undefined;
    for (const k of keys) {
      if (typeof obj[k] === "number" && Number.isFinite(obj[k])) return obj[k];
    }
    return undefined;
  }

  function extract(payload) {
    return {
      total: pick(payload, TOTAL_KEYS),
      delta: pick(payload, DELTA_KEYS),
      version: pick(payload, VERSION_KEYS),
    };
  }

  function create() {
    return { rows: [], highVersion: -1, volumeTotal: null, volumeVersion: null };
  }

  /* Merge a status/retirement reply: it has a total and version but no delta,
   * so it only advances the displayed volume total. */
  function mergeVolume(ledger, payload) {
    const p = extract(payload);
    if (p.version === undefined || p.total === undefined) return ledger;
    if (p.version >= ledger.highVersion) {
      ledger.highVersion = p.version;
      ledger.volumeTotal = p.total;
      ledger.volumeVersion = p.version;
    }
    return ledger;
  }

  /* Record an overwrite/discard reply.  A row is always added when a delta is
   * present, even if a newer reply already arrived; rows are kept ordered by
   * version (descending) so the page shows each per-disk/per-block change. */
  function recordOperation(ledger, payload, meta) {
    const p = extract(payload);
    if (p.delta === undefined) return ledger;
    const info = meta || {};
    ledger.rows.push({
      version: p.version,
      operation: info.operation || "",
      clone: info.clone || payload.clone || "",
      blockNo: info.blockNo !== undefined ? info.blockNo : payload.block_no,
      delta: p.delta,
      total: p.total,
    });
    ledger.rows.sort((a, b) => {
      const av = typeof a.version === "number" ? a.version : -1;
      const bv = typeof b.version === "number" ? b.version : -1;
      return bv - av;
    });
    if (ledger.rows.length > 200) ledger.rows.length = 200;
    mergeVolume(ledger, payload);
    return ledger;
  }

  return { create, extract, mergeVolume, recordOperation };
});
