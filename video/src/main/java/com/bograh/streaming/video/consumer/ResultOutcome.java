package com.bograh.streaming.video.consumer;

/** What a result did; returned for tests and logs. */
public enum ResultOutcome {
  /** The video changed and its event was written. */
  APPLIED,
  /** The inbox has already seen this event ID (ADR-0035). */
  DUPLICATE,
  /** The precondition failed (ADR-0042): logged and counted in video.results.rejected. */
  REJECTED,
  /** Nothing to do by design (thumbnail outcomes never change the lifecycle, ADR-0050). */
  IGNORED
}
