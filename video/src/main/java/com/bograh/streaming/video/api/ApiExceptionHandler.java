package com.bograh.streaming.video.api;

import com.bograh.streaming.video.domain.InvalidCursorException;
import com.bograh.streaming.video.domain.InvalidStateException;
import com.bograh.streaming.video.domain.VideoNotFoundException;
import com.bograh.streaming.video.identity.UnauthenticatedException;
import com.bograh.streaming.video.service.InvalidRequestException;
import com.bograh.streaming.video.service.UploadIncompleteException;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.servlet.mvc.method.annotation.ResponseEntityExceptionHandler;
import software.amazon.awssdk.core.exception.SdkException;

/** RFC 9457 problem details for every error (spec §4.3). */
@RestControllerAdvice
class ApiExceptionHandler extends ResponseEntityExceptionHandler {

  private static final Logger log = LoggerFactory.getLogger(ApiExceptionHandler.class);

  @ExceptionHandler(VideoNotFoundException.class)
  ProblemDetail notFound(VideoNotFoundException e) {
    return ProblemDetail.forStatusAndDetail(HttpStatus.NOT_FOUND, e.getMessage());
  }

  @ExceptionHandler(UnauthenticatedException.class)
  ProblemDetail unauthenticated(UnauthenticatedException e) {
    return ProblemDetail.forStatusAndDetail(HttpStatus.UNAUTHORIZED, e.getMessage());
  }

  @ExceptionHandler(InvalidStateException.class)
  ProblemDetail conflict(InvalidStateException e) {
    return ProblemDetail.forStatusAndDetail(HttpStatus.CONFLICT, e.getMessage());
  }

  @ExceptionHandler(UploadIncompleteException.class)
  ProblemDetail uploadIncomplete(UploadIncompleteException e) {
    return ProblemDetail.forStatusAndDetail(HttpStatus.UNPROCESSABLE_CONTENT, e.getMessage());
  }

  @ExceptionHandler({InvalidRequestException.class, InvalidCursorException.class})
  ProblemDetail badRequest(RuntimeException e) {
    return ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, e.getMessage());
  }

  @ExceptionHandler({CallNotPermittedException.class, SdkException.class})
  ProblemDetail storageUnavailable(RuntimeException e) {
    log.warn("Storage call failed", e);
    return ProblemDetail.forStatusAndDetail(HttpStatus.SERVICE_UNAVAILABLE, "Storage is unavailable; retry later");
  }
}
