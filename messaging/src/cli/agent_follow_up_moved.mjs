// Superseded work (acad-48 T3): when the daemon's `owed_by` names a thread other than the one the caller
// named, the debt moved to the open successor's holder and thread (thread.history follows the operator's
// supersede chain), so the follow-up is committed there and says where the work moved from.

const shortId = (id) =>
  String(id ?? "")
    .replace(/^cnv_/, "")
    .slice(0, 8);

/** `{ thread, owed }` to commit to: the named thread as it is, or the successor's thread with `owed.moved_from`. */
export async function followUpTarget({ thread, owed, headerOf }) {
  const successor = owed.conversation_id;
  if (!successor || successor === thread.conversation_id)
    return { thread, owed };
  return {
    thread: await headerOf(successor),
    owed: { ...owed, moved_from: shortId(thread.conversation_id) },
  };
}

/** The confirmation's thread words: the thread's short id, and where the work moved from when it moved. */
export const threadParts = (thread, owed) => [
  shortId(thread.conversation_id),
  ...(owed.moved_from ? [`work moved from thread ${owed.moved_from}`] : []),
];
