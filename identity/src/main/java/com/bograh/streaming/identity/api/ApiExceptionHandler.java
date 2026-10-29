package com.bograh.streaming.identity.api;

import com.bograh.streaming.identity.user.EmailTakenException;
import com.bograh.streaming.identity.user.UserNotFoundException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.servlet.mvc.method.annotation.ResponseEntityExceptionHandler;

/** RFC 9457 problem details for the account API only; the pages render their own errors. */
@RestControllerAdvice(assignableTypes = AccountController.class)
class ApiExceptionHandler extends ResponseEntityExceptionHandler {

  @ExceptionHandler(UnauthenticatedException.class)
  ProblemDetail unauthenticated(UnauthenticatedException e) {
    return ProblemDetail.forStatusAndDetail(HttpStatus.UNAUTHORIZED, e.getMessage());
  }

  @ExceptionHandler(UserNotFoundException.class)
  ProblemDetail notFound(UserNotFoundException e) {
    return ProblemDetail.forStatusAndDetail(HttpStatus.NOT_FOUND, e.getMessage());
  }

  @ExceptionHandler(EmailTakenException.class)
  ProblemDetail conflict(EmailTakenException e) {
    return ProblemDetail.forStatusAndDetail(HttpStatus.CONFLICT, e.getMessage());
  }
}
