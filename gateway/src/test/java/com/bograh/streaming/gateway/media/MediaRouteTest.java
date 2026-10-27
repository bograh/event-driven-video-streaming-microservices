package com.bograh.streaming.gateway.media;

import com.bograh.streaming.gateway.testsupport.GatewayTest;
import com.bograh.streaming.gateway.testsupport.Storage;
import java.net.URI;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.http.MediaType;

class MediaRouteTest extends GatewayTest {

  private static final String TEN_BYTES = "0123456789";
  private final String id = UUID.randomUUID().toString();

  @Test
  void servesAPlaylistWithItsMetadata() {
    Storage.put(Storage.MEDIA_BUCKET, id + "/hls/master.m3u8", "application/vnd.apple.mpegurl", TEN_BYTES);

    client.get().uri("/media/{id}/hls/master.m3u8", id).exchange()
        .expectStatus().isOk()
        .expectHeader().contentType("application/vnd.apple.mpegurl")
        .expectHeader().contentLength(10)
        .expectHeader().valueEquals("Cache-Control", "no-cache")
        .expectHeader().valueEquals("Accept-Ranges", "bytes")
        .expectHeader().exists("ETag")
        .expectHeader().exists("Last-Modified")
        .expectBody(String.class).isEqualTo(TEN_BYTES);
  }

  @Test
  void segmentsAndThumbnailsAreCachedForAnHour() {
    Storage.put(Storage.MEDIA_BUCKET, id + "/hls/360p/seg_00001.m4s", "video/iso.segment", TEN_BYTES);
    Storage.put(Storage.MEDIA_BUCKET, id + "/thumbnails/poster.jpg", "image/jpeg", TEN_BYTES);

    client.get().uri("/media/{id}/hls/360p/seg_00001.m4s", id).exchange()
        .expectStatus().isOk()
        .expectHeader().valueEquals("Cache-Control", "public, max-age=3600")
        .expectBody().returnResult();
    client.get().uri("/media/{id}/thumbnails/poster.jpg", id).exchange()
        .expectStatus().isOk()
        .expectHeader().contentType(MediaType.IMAGE_JPEG)
        .expectHeader().valueEquals("Cache-Control", "public, max-age=3600")
        .expectBody().returnResult();
  }

  @Test
  void passesRangeRequestsThrough() {
    Storage.put(Storage.MEDIA_BUCKET, id + "/hls/360p/seg_00001.m4s", "video/iso.segment", TEN_BYTES);

    client.get().uri("/media/{id}/hls/360p/seg_00001.m4s", id).header("Range", "bytes=2-4").exchange()
        .expectStatus().isEqualTo(206)
        .expectHeader().valueEquals("Content-Range", "bytes 2-4/10")
        .expectHeader().contentLength(3)
        .expectBody(String.class).isEqualTo("234");
  }

  @Test
  void anUnsatisfiableRangeIs416() {
    Storage.put(Storage.MEDIA_BUCKET, id + "/hls/360p/seg_00001.m4s", "video/iso.segment", TEN_BYTES);

    client.get().uri("/media/{id}/hls/360p/seg_00001.m4s", id).header("Range", "bytes=50-60").exchange()
        .expectStatus().isEqualTo(416)
        .expectBody().returnResult();
  }

  @Test
  void answersConditionalRequestsWith304() {
    Storage.put(Storage.MEDIA_BUCKET, id + "/hls/master.m3u8", "application/vnd.apple.mpegurl", TEN_BYTES);
    String etag = client.get().uri("/media/{id}/hls/master.m3u8", id).exchange()
        .expectStatus().isOk()
        .expectBody().returnResult().getResponseHeaders().getETag();

    client.get().uri("/media/{id}/hls/master.m3u8", id).header("If-None-Match", etag).exchange()
        .expectStatus().isNotModified()
        .expectHeader().valueEquals("Cache-Control", "no-cache")
        .expectBody().returnResult();
  }

  @Test
  void headReturnsMetadataWithoutABody() {
    Storage.put(Storage.MEDIA_BUCKET, id + "/thumbnails/poster.jpg", "image/jpeg", TEN_BYTES);

    client.head().uri("/media/{id}/thumbnails/poster.jpg", id).exchange()
        .expectStatus().isOk()
        .expectHeader().contentType(MediaType.IMAGE_JPEG)
        .expectHeader().contentLength(10)
        .expectHeader().exists("ETag")
        .expectBody().isEmpty();
  }

  @Test
  void missingObjectsAre404() {
    client.get().uri("/media/{id}/hls/master.m3u8", id).exchange()
        .expectStatus().isNotFound()
        .expectHeader().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON)
        .expectBody().returnResult();
    client.head().uri("/media/{id}/hls/master.m3u8", id).exchange().expectStatus().isNotFound()
        .expectBody().returnResult();
  }

  @Test
  void rawUploadsCannotBeReached() {
    Storage.put(Storage.UPLOADS_BUCKET, id + "/source", "video/mp4", "secret");

    client.get().uri("/media/{id}/source", id).exchange().expectStatus().isNotFound()
        .expectBody().returnResult();
  }

  /** Absolute URIs, so the client sends the path exactly as written. */
  @ParameterizedTest
  @ValueSource(strings = {"/../uploads/x", "/hls/../../x", "/%2e%2e/x", "/hls%2Fmaster.m3u8"})
  void traversalIsRejected(String suffix) {
    client.get().uri(URI.create("http://localhost:" + port + "/media/" + id + suffix)).exchange()
        .expectStatus().isBadRequest()
        .expectBody().returnResult();
  }

  @Test
  void aPathWithoutAVideoIdIsRejected() {
    client.get().uri("/media/not-a-uuid/hls/master.m3u8").exchange().expectStatus().isBadRequest()
        .expectBody().returnResult();
  }

  @Test
  void otherMethodsAre405() {
    client.post().uri("/media/{id}/hls/master.m3u8", id).exchange()
        .expectStatus().isEqualTo(405)
        .expectHeader().valueEquals("Allow", "GET, HEAD")
        .expectBody().returnResult();
    client.delete().uri("/media/{id}/hls/master.m3u8", id).exchange().expectStatus().isEqualTo(405)
        .expectBody().returnResult();
  }
}
