// The outer provider and the runtime that actually ran, apart, as they travel on a run
// result into history, pending markers and reports. Absent on records that predate them.
export function runtimeFields(source) {
  return {
    provider: source?.provider ?? null,
    actual_runtime: source?.actual_runtime ?? null,
  };
}
