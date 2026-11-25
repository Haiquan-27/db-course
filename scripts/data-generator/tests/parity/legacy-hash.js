/**
 * @fileoverview sha256 of the frozen legacy oracle, asserted by
 * `tests/parity/journey-parity.test.js`.
 *
 * `legacy/user-journey-generator.legacy.js` is a byte-for-byte copy of
 * `user-journey-generator.js` taken immediately before the implementation moved to
 * `lib/journey.js`. It must never be edited: if it changes, the parity test stops
 * proving anything.
 *
 * Re-baselining (only if the *online* behaviour is intentionally changed):
 *   shasum -a 256 tests/parity/legacy/user-journey-generator.legacy.js
 * then replace the hash below and say so in the commit message.
 */

export const LEGACY_SHA256 = '4e73efd86cbcaaaae858c0f8cf3991668a82e346e7348d1a8caa2aac1ca19d0d';
