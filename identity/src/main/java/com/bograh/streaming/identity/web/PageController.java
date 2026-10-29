package com.bograh.streaming.identity.web;

import org.springframework.stereotype.Controller;
import org.springframework.web.bind.annotation.GetMapping;

/** Identity's simple pages (ADR-0120, spec §4.5). Login itself is Spring Security's form login. */
@Controller
class PageController {

  @GetMapping("/login")
  String login() {
    return "login";
  }

  /** The device flow's verification URI; {@code ?user_code=} pre-fills the form (ADR-0114). */
  @GetMapping("/activate")
  String activate() {
    return "activate";
  }

  @GetMapping("/activated")
  String activated() {
    return "activated";
  }

  /** Where registration lands when no sign-in was in progress. */
  @GetMapping("/welcome")
  String welcome() {
    return "welcome";
  }
}
