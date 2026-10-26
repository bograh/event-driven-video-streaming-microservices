package com.bograh.streaming.video.service;

/** The uploaded object is missing, incomplete or the wrong size (HTTP 422). */
public class UploadIncompleteException extends RuntimeException {
  public UploadIncompleteException(String message) { super(message); }
}
