// Live sockets, one per host_id (design §15 M4).
export function createHub(store) {
  const live = new Map();
  return {
    live,
    online: (id) => live.has(id),
    nudge: (id) => live.get(id)?.send({ t: "nudge", head_seq: store.head(id) }),
  };
}
