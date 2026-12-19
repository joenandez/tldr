// Optional integration: Subspace reply mirror. An inbound channel reply is also
// delivered to each route of this app that already holds the thread. A route
// belongs to it when its selector is 'subspace' or 'subspace-*' (substr, not LIKE:
// LIKE is case-insensitive). Without such routes the rule matches nothing.
export const REPLY_MIRROR_ROUTE_SQL =
  "(r.selector = 'subspace' OR substr(r.selector, 1, 9) = 'subspace-')";
