package com.bograh.streaming.identity.events;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;

class TopicsManifestTest {

  @Test
  void everyTopicIdentityProducesIsProvisioned() throws Exception {
    List<String> lines = Files.readAllLines(Path.of("../deploy/compose/kafka/topics.conf")).stream()
        .map(String::strip)
        .filter(line -> !line.isEmpty() && !line.startsWith("#"))
        .toList();

    assertThat(lines.stream().map(line -> line.split("\\s+")[0]))
        .contains(Topics.USER_REGISTERED, Topics.USER_DETAILS_CHANGED, Topics.USER_DELETED, Topics.USER_STATE);
    assertThat(lines).anySatisfy(line ->
        assertThat(line).startsWith(Topics.USER_STATE + " ").contains("cleanup.policy=compact"));
  }
}
