package com.bograh.streaming.gateway.resilience;

import com.bograh.streaming.gateway.web.Problems;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.reactive.function.server.RequestPredicates;
import org.springframework.web.reactive.function.server.RouterFunction;
import org.springframework.web.reactive.function.server.RouterFunctions;
import org.springframework.web.reactive.function.server.ServerResponse;

/** The CircuitBreaker filters forward here when a route fails or its breaker is open (ADR-0110). */
@Configuration(proxyBeanMethods = false)
public class FallbackConfiguration {

  @Bean
  RouterFunction<ServerResponse> fallbackRoutes() {
    return RouterFunctions.route(RequestPredicates.path("/fallback/video"),
            request -> Problems.serviceUnavailable("The video service is unavailable"))
        .andRoute(RequestPredicates.path("/fallback/identity"),
            request -> Problems.serviceUnavailable("The identity service is unavailable"));
  }
}
