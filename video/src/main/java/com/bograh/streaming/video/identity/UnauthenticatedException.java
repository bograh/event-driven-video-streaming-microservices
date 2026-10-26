package com.bograh.streaming.video.identity;

/** No user on an endpoint that needs one (HTTP 401). */
public class UnauthenticatedException extends RuntimeException {
  public UnauthenticatedException() { super("Authentication required"); }
}
