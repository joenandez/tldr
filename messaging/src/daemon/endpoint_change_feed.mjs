// Endpoint change capture: TEMP triggers call a JS function on every endpoints /
// resume_requests write, and a microtask pushes `endpoint.changed` frames to
// endpoint.subscribe connections. Covers every write site without touching them.
import {
  endpointOwnerById,
  projectEndpointById,
} from "./ops/endpoint_list.mjs";

export const ENDPOINT_SUBSCRIBER_MAX_BUFFER = 1024 * 1024;

const TRIGGERS = [
  "CREATE TEMP TRIGGER IF NOT EXISTS tb_endpoints_ai AFTER INSERT ON main.endpoints BEGIN SELECT tb_endpoint_changed(NEW.id); END",
  "CREATE TEMP TRIGGER IF NOT EXISTS tb_endpoints_au AFTER UPDATE ON main.endpoints BEGIN SELECT tb_endpoint_changed(NEW.id); END",
  "CREATE TEMP TRIGGER IF NOT EXISTS tb_endpoints_ad AFTER DELETE ON main.endpoints BEGIN SELECT tb_endpoint_changed(OLD.id, OLD.created_by_app_id, OLD.authority_name); END",
  "CREATE TEMP TRIGGER IF NOT EXISTS tb_resume_requests_ai AFTER INSERT ON main.resume_requests BEGIN SELECT tb_endpoint_changed(NEW.endpoint_id); END",
  "CREATE TEMP TRIGGER IF NOT EXISTS tb_resume_requests_au AFTER UPDATE ON main.resume_requests BEGIN SELECT tb_endpoint_changed(NEW.endpoint_id); END",
];

function dropSlowSubscriber(eventBus, logger, record) {
  eventBus.dropEndpointSubscriber(record);
  logger.warn({ event: "endpoint_subscriber_dropped", app_id: record.appId });
  record.connection.close();
}

const isClosed = ({ row, projection }) =>
  Boolean(row.closed_at) || projection.state === "closed";

// A live row is sent unless the subscriber already has this exact projection.
function freshFrame(record, endpointId, projection) {
  const serialized = JSON.stringify(projection);
  if (record.lastSent.get(endpointId) === serialized) return null;
  record.lastSent.set(endpointId, serialized);
  return { endpoint: projection };
}

const sees = (record, owner) =>
  Boolean(owner) &&
  record.appId === owner.appId &&
  record.authorities.includes(owner.authority);

// Returns the frame for this subscriber, or null when nothing should be sent.
function frameFor(record, { endpointId, owner, projected }) {
  if (!sees(record, owner)) return null;
  if (projected && !isClosed(projected))
    return freshFrame(record, endpointId, projected.projection);
  // Closed or deleted: forget it; a deleted row is sent as its id only.
  record.lastSent.delete(endpointId);
  return projected
    ? { endpoint: projected.projection }
    : { endpoint_id: endpointId, removed: true };
}

function deliver({ eventBus, logger }, record, frame) {
  try {
    if (record.connection.writableLength() > ENDPOINT_SUBSCRIBER_MAX_BUFFER) {
      dropSlowSubscriber(eventBus, logger, record);
      return;
    }
    record.connection.pushEvent("endpoint.changed", frame);
  } catch (err) {
    eventBus.dropEndpointSubscriber(record);
    logger.warn({
      event: "endpoint_push_failed",
      app_id: record.appId,
      message: err.message,
    });
  }
}

function pushChange(context, project, [endpointId, deleted]) {
  const stored = endpointOwnerById(context, endpointId);
  const owner = stored
    ? { appId: stored.created_by_app_id, authority: stored.authority_name }
    : deleted;
  const records = context.eventBus.endpointSubscribers();
  // Cheap owner check first: the full projection runs only if someone may see it.
  if (!records.some((record) => sees(record, owner))) return;
  const change = {
    endpointId,
    owner,
    projected: stored ? project(context, endpointId) : null,
  };
  for (const record of records) {
    const frame = frameFor(record, change);
    if (frame) deliver(context, record, frame);
  }
}

function flushBatch(context, project, batch) {
  try {
    for (const entry of batch) pushChange(context, project, entry);
  } catch (err) {
    context.logger.warn({
      event: "endpoint_change_flush_failed",
      message: err.message,
      stack: err.stack,
    });
  }
}

function markDirty(dirty, endpointId, deleted) {
  // A delete is the final word; never let a later re-read mask it.
  if (deleted || !dirty.get(endpointId)) dirty.set(endpointId, deleted);
}

// Never throws: a throw inside a trigger would abort the endpoint write.
function registerTriggerFunction({ db, logger }, markChanged) {
  db.function(
    "tb_endpoint_changed",
    { deterministic: false, varargs: true },
    (...args) => {
      try {
        markChanged(...args);
      } catch (err) {
        logger.warn({
          event: "endpoint_change_mark_failed",
          message: err.message,
        });
      }
      return null;
    },
  );
}

export function installEndpointChangeFeed(context) {
  const project = context.endpointProjector ?? projectEndpointById;
  let dirty = new Map();

  const flush = () => {
    const batch = dirty;
    dirty = new Map();
    flushBatch(context, project, batch);
  };

  const markChanged = (endpointId, appId, authority) => {
    if (!context.eventBus.hasEndpointSubscribers()) return;
    const first = dirty.size === 0;
    markDirty(
      dirty,
      endpointId,
      appId === undefined ? null : { appId, authority },
    );
    // queueMicrotask, not afterCommit(), because afterCommit outside a transaction runs inline mid-statement inside the trigger; withTransaction is synchronous so the microtask runs after COMMIT.
    if (first) queueMicrotask(flush);
  };

  registerTriggerFunction(context, markChanged);
  for (const sql of TRIGGERS) context.db.exec(sql);
}
