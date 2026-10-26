package com.bograh.streaming.video.domain;

/** Video lifecycle states (ADR-0097). */
public enum VideoStatus {
  AWAITING_UPLOAD,
  PROCESSING,
  READY,
  FAILED,
  EXPIRED,
  DELETED
}
