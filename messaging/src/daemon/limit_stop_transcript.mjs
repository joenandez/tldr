// Did a provider usage limit cut this session off mid-turn? (tldr-7, `recovery limit-ended`)
// The record rules and the tail read are shared with the CLI and live in runtimes/limit_transcript_records.mjs;
// finding a session's file is limit_transcript_locator.mjs.

export {
  TAIL_BYTES,
  lastLimitStop,
  readTailLines,
  sinceNote,
  transcriptSignature,
} from "../runtimes/limit_transcript_records.mjs";
export {
  encodeCwd,
  findTranscript,
  isSafeStopId,
  transcriptLocator,
} from "./limit_transcript_locator.mjs";
