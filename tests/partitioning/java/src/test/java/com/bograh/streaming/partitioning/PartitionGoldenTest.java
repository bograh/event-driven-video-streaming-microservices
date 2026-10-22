package com.bograh.streaming.partitioning;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Stream;
import org.apache.kafka.clients.producer.internals.BuiltInPartitioner;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/** The Java producer's keyed-record partitioning must match the shared golden file (ADR-0033). */
class PartitionGoldenTest {

  private static final Path GOLDEN = Path.of("../golden.tsv");

  static List<String[]> rows() throws IOException {
    return Files.readAllLines(GOLDEN, UTF_8).stream()
        .filter(l -> !l.isBlank() && !l.startsWith("#"))
        .map(l -> l.split("\t"))
        .toList();
  }

  static Stream<Arguments> goldenRows() throws IOException {
    return rows().stream()
        .map(p -> Arguments.of(p[0], Integer.parseInt(p[1]), Integer.parseInt(p[2])));
  }

  @Test
  void goldenFileHasAllRows() throws IOException {
    assertThat(rows()).hasSize(24);
  }

  @ParameterizedTest(name = "{0} over {1} partitions -> {2}")
  @MethodSource("goldenRows")
  void defaultProducerPartitionMatchesGolden(String key, int partitions, int expected) {
    assertThat(BuiltInPartitioner.partitionForKey(key.getBytes(UTF_8), partitions)).isEqualTo(expected);
  }
}
