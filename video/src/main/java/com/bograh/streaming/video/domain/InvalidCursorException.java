package com.bograh.streaming.video.domain;

/** A page cursor that this service did not issue. */
public class InvalidCursorException extends RuntimeException {
  public InvalidCursorException() { super("Invalid cursor"); }
}
