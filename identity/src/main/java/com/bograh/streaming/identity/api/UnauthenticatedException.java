package com.bograh.streaming.identity.api;

class UnauthenticatedException extends RuntimeException {

  UnauthenticatedException() {
    super("Authentication required");
  }
}
