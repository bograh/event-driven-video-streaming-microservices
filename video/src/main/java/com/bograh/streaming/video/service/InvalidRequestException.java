package com.bograh.streaming.video.service;

/** A request that is well-formed but not acceptable (HTTP 400). */
public class InvalidRequestException extends RuntimeException {
  public InvalidRequestException(String message) { super(message); }
}
