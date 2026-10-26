package com.bograh.streaming.video.domain;

/** Why processing failed (ADR-0094). Names match the contract enum without its FAILURE_REASON_ prefix. */
public enum FailureReason {
  INVALID_INPUT,
  UNSUPPORTED_FORMAT,
  PROCESSING_ERROR,
  ATTEMPTS_EXHAUSTED,
  TIMED_OUT
}
