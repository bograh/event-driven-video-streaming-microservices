package com.bograh.streaming.gateway.dev;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.core.io.ClassPathResource;
import org.springframework.core.io.Resource;
import org.springframework.http.MediaType;
import org.springframework.web.reactive.function.server.RequestPredicates;
import org.springframework.web.reactive.function.server.RouterFunction;
import org.springframework.web.reactive.function.server.RouterFunctions;
import org.springframework.web.reactive.function.server.ServerResponse;

/**
 * The HLS test player at /dev/player?video={id}, dev profile only (ADR-0100). The page lives outside
 * static/, so Boot never serves it on its own. The SPA replaces it in phase 6.
 */
@Configuration(proxyBeanMethods = false)
@Profile("dev")
public class DevPlayerConfiguration {

  @Bean
  RouterFunction<ServerResponse> devPlayerRoutes() {
    Resource page = new ClassPathResource("dev/player.html");
    return RouterFunctions.route(RequestPredicates.GET("/dev/player"),
        request -> ServerResponse.ok().contentType(MediaType.TEXT_HTML).bodyValue(page));
  }
}
