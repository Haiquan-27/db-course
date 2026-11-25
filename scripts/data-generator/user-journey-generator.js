/**
 * @fileoverview Re-export shim — the implementation now lives in `lib/journey.js`
 * so the online coordinators and the offline dataset generator share one copy.
 *
 * Existing importers (`master-coordinator.js`) need no change:
 *   import { UserJourneyGenerator, buildUserProfile } from './user-journey-generator.js';
 *
 * Behaviour is unchanged: `lib/journey.js` keeps the default path's
 * `Math.random()` call order and count identical — see `tests/parity/`.
 *
 * The Markov templates that used to be private to this module are now exported
 * from `lib/markov.js` under explicit names:
 *   - `DEFAULT_JOURNEY_TEMPLATES` (the V1 set this module always used)
 *   - `REALTIME_JOURNEY_TEMPLATES` (the V2 set used by realtime-generator.js)
 */

export { UserJourneyGenerator, buildUserProfile } from './lib/journey.js';
export { DEFAULT_JOURNEY_TEMPLATES, REALTIME_JOURNEY_TEMPLATES } from './lib/markov.js';
export {
  STATE_TO_EVENT_TYPE,
  STATE_TO_URL,
  STATE_TO_PAGE_NAME,
  DEVICE_TYPES,
  OS_TYPES,
  REALTIME_DEVICE_TYPES,
  REALTIME_OS_TYPES,
  USER_AGENTS,
  getElementId,
  getPageUrl,
  getExtraData,
  withClickCoords,
} from './lib/event-schema.js';
