package com.bograh.streaming.video.domain;

/** The operation is not allowed in the video's current state (HTTP 409). */
public class InvalidStateException extends RuntimeException {
  public InvalidStateException(String message) { super(message); }
}
