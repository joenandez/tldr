import { randomUUID } from 'node:crypto';
import { captureIdentity } from './identity_capture.mjs';

export function mintSessionId() {
  return randomUUID();
}

// The first session id a captured output names; null when it names none or fails strict capture.
export function parseCapturedSessionId(spec, io = {}) {
  return captureIdentity(spec, io).identity?.session_id ?? null;
}

export function resolveSidecarDiff({ before = [], after = [] } = {}) {
  const beforeSet = new Set(before);
  const newIds = after.filter(id => !beforeSet.has(id));
  const count = newIds.length;
  if (count === 1) {
    return { session_id: newIds[0], resume_confidence: 'high', resume_candidates: [newIds[0]] };
  }
  if (count === 2 || count === 3) {
    return { session_id: null, resume_confidence: 'low', resume_candidates: newIds };
  }
  return { session_id: null, resume_confidence: null, resume_candidates: [] };
}
