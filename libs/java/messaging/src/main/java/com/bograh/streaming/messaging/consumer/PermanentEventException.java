package com.bograh.streaming.messaging.consumer;

/** A failure that will repeat on every attempt; the record goes straight to the DLT (ADR-0036). */
public class PermanentEventException extends RuntimeException {
  public PermanentEventException(String message) { super(message); }
  public PermanentEventException(String message, Throwable cause) { super(message, cause); }
}
