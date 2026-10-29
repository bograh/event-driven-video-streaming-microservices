package com.bograh.streaming.gateway.web;

import java.nio.charset.StandardCharsets;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ProblemDetail;
import org.springframework.http.server.reactive.ServerHttpResponse;
import org.springframework.web.reactive.function.server.ServerResponse;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

/** RFC 9457 problem responses. */
public final class Problems {

  /** ADR-0110: how long a client should wait before retrying an unavailable dependency. */
  public static final String RETRY_AFTER_SECONDS = "30";

  private Problems() {}

  public static Mono<ServerResponse> response(HttpStatus status, String detail) {
    return ServerResponse.status(status)
        .contentType(MediaType.APPLICATION_PROBLEM_JSON)
        .bodyValue(ProblemDetail.forStatusAndDetail(status, detail));
  }

  /** 503 with {@code Retry-After} (ADR-0110). */
  public static Mono<ServerResponse> serviceUnavailable(String detail) {
    HttpStatus status = HttpStatus.SERVICE_UNAVAILABLE;
    return ServerResponse.status(status)
        .header(HttpHeaders.RETRY_AFTER, RETRY_AFTER_SECONDS)
        .contentType(MediaType.APPLICATION_PROBLEM_JSON)
        .bodyValue(ProblemDetail.forStatusAndDetail(status, detail));
  }

  /**
   * For gateway filters, which write the response themselves. {@code constantDetail} is written into the
   * JSON unescaped, so it must be a constant or configuration-controlled text, never request input.
   */
  /** {@link #write} for 503, with {@code Retry-After} (ADR-0110). */
  public static Mono<Void> writeUnavailable(ServerWebExchange exchange, String constantDetail) {
    exchange.getResponse().getHeaders().set(HttpHeaders.RETRY_AFTER, RETRY_AFTER_SECONDS);
    return write(exchange, HttpStatus.SERVICE_UNAVAILABLE, constantDetail);
  }

  public static Mono<Void> write(ServerWebExchange exchange, HttpStatus status, String constantDetail) {
    ServerHttpResponse response = exchange.getResponse();
    response.setStatusCode(status);
    response.getHeaders().setContentType(MediaType.APPLICATION_PROBLEM_JSON);
    String json = "{\"type\":\"about:blank\",\"title\":\"%s\",\"status\":%d,\"detail\":\"%s\"}"
        .formatted(status.getReasonPhrase(), status.value(), constantDetail);
    return response.writeWith(Mono.just(response.bufferFactory().wrap(json.getBytes(StandardCharsets.UTF_8))));
  }
}
