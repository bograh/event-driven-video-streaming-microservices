package com.bograh.streaming.video.identity;

import java.util.Arrays;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import org.jspecify.annotations.Nullable;
import org.springframework.core.MethodParameter;
import org.springframework.web.bind.support.WebDataBinderFactory;
import org.springframework.web.context.request.NativeWebRequest;
import org.springframework.web.method.support.HandlerMethodArgumentResolver;
import org.springframework.web.method.support.ModelAndViewContainer;

/**
 * Resolves {@code CurrentUser} (required: 401 when missing) and {@code Optional<CurrentUser>} from the
 * gateway's identity headers. Video trusts them (ADR-0017); the gateway strips client-sent copies.
 */
public class CurrentUserArgumentResolver implements HandlerMethodArgumentResolver {

  public static final String USER_ID_HEADER = "X-User-Id";
  public static final String USER_ROLES_HEADER = "X-User-Roles";

  @Override
  public boolean supportsParameter(MethodParameter parameter) {
    return parameter.nestedIfOptional().getNestedParameterType() == CurrentUser.class;
  }

  @Override
  public Object resolveArgument(MethodParameter parameter, @Nullable ModelAndViewContainer mavContainer,
      NativeWebRequest request, @Nullable WebDataBinderFactory binderFactory) {
    Optional<CurrentUser> user = Optional.ofNullable(request.getHeader(USER_ID_HEADER))
        .map(String::strip)
        .filter(id -> !id.isEmpty())
        .map(id -> new CurrentUser(id, roles(request.getHeader(USER_ROLES_HEADER))));
    if (parameter.getParameterType() == Optional.class) return user;
    return user.orElseThrow(UnauthenticatedException::new);
  }

  static Set<String> roles(@Nullable String header) {
    if (header == null) return Set.of();
    return Arrays.stream(header.split(","))
        .map(String::strip)
        .filter(role -> !role.isEmpty())
        .collect(Collectors.toUnmodifiableSet());
  }
}
