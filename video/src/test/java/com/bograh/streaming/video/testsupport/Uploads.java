package com.bograh.streaming.video.testsupport;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;

/** Plays the client: PUTs bytes to a pre-signed URL. */
public final class Uploads {

  private static final HttpClient HTTP = HttpClient.newHttpClient();

  private Uploads() {}

  /** Returns the part's ETag, as a browser would read it. */
  public static String put(String url, byte[] body) {
    try {
      HttpResponse<String> response = HTTP.send(
          HttpRequest.newBuilder(URI.create(url)).PUT(HttpRequest.BodyPublishers.ofByteArray(body)).build(),
          HttpResponse.BodyHandlers.ofString());
      if (response.statusCode() != 200) {
        throw new AssertionError("PUT failed: " + response.statusCode() + " " + response.body());
      }
      return response.headers().firstValue("ETag").orElseThrow();
    } catch (java.io.IOException e) {
      throw new java.io.UncheckedIOException(e);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    }
  }
}
