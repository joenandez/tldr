import { isTightbeamHook as isOwned } from "./hooks_install.mjs";

const eventKey = (event) =>
  event.replace(/([a-z0-9])([A-Z])/g, "$1_$2").toLowerCase();
const stateKey = ({ file, event, group, hook }) =>
  `${file}:${eventKey(event)}:${group}:${hook}`;
export { isOwned };

export function ownedHookCount(settings) {
  return Object.values(settings?.hooks ?? {}).reduce(
    (count, groups) =>
      count +
      (Array.isArray(groups) ? groups : []).reduce(
        (eventCount, group) =>
          eventCount +
          (Array.isArray(group?.hooks)
            ? group.hooks.filter(isOwned).length
            : 0),
        0,
      ),
    0,
  );
}

function mapGroup({ group, event, oldGroup, newGroup, mapping }) {
  if (!Array.isArray(group?.hooks)) {
    mapping.nextGroup++;
    return group;
  }
  const retained = group.hooks.filter((hook) => !isOwned(hook));
  if (retained.length === group.hooks.length) {
    group.hooks.forEach((_, index) =>
      mapping.positions.set(
        stateKey({ file: "/file", event, group: oldGroup, hook: index }),
        [newGroup, index],
      ),
    );
    mapping.nextGroup++;
    return group;
  }
  if (retained.length) {
    let newHook = 0;
    group.hooks.forEach((hook, index) => {
      if (!isOwned(hook))
        mapping.positions.set(
          stateKey({ file: "/file", event, group: oldGroup, hook: index }),
          [newGroup, newHook++],
        );
    });
    mapping.nextGroup++;
  }
  return retained.length ? { ...group, hooks: retained } : null;
}

function planEvent(groups, event, mapping) {
  if (!Array.isArray(groups)) return groups;
  const retained = [];
  groups.forEach((group, oldGroup) => {
    const mapped = mapGroup({
      group,
      event,
      oldGroup,
      newGroup: mapping.nextGroup,
      mapping,
    });
    if (mapped !== null) retained.push(mapped);
  });
  return retained;
}

export function planned(settings) {
  const next = structuredClone(settings);
  const mapping = { positions: new Map(), nextGroup: 0 };
  for (const [event, groups] of Object.entries(settings.hooks ?? {})) {
    mapping.nextGroup = 0;
    const retained = planEvent(groups, event, mapping);
    if (Array.isArray(retained) && retained.length)
      next.hooks[event] = retained;
    else if (Array.isArray(retained)) delete next.hooks[event];
  }
  if (!Object.keys(next.hooks ?? {}).length) delete next.hooks;
  return { next, mapping: mapping.positions };
}

function collectAffected(declaredHooks, file, mapping) {
  const oldKeys = new Set();
  const newKeys = new Map();
  for (const [event, groups] of Object.entries(declaredHooks ?? {})) {
    if (!Array.isArray(groups)) continue;
    groups.forEach((group, gi) =>
      (group.hooks ?? []).forEach((hook, hi) => {
        const key = stateKey({ file, event, group: gi, hook: hi });
        const mapped = mapping.get(
          stateKey({ file: "/file", event, group: gi, hook: hi }),
        );
        if (isOwned(hook)) oldKeys.add(key);
        if (!mapped) return;
        const nextKey = stateKey({
          file,
          event,
          group: mapped[0],
          hook: mapped[1],
        });
        if (nextKey !== key) {
          oldKeys.add(key);
          oldKeys.add(nextKey);
        }
        newKeys.set(nextKey, key);
      }),
    );
  }
  return { oldKeys, newKeys };
}

export function desiredState({ declaredHooks, file, userState, mapping }) {
  const { oldKeys, newKeys } = collectAffected(declaredHooks, file, mapping);
  const changed = new Map();
  for (const [newKey, oldKey] of newKeys) {
    if (!oldKeys.has(oldKey) && !oldKeys.has(newKey)) continue;
    const previous = userState[oldKey];
    // Preserve the exact prior approval, including a stale hash reported modified.
    changed.set(newKey, previous ? structuredClone(previous) : {});
  }
  for (const key of oldKeys) if (!newKeys.has(key)) changed.set(key, {});
  return changed;
}
