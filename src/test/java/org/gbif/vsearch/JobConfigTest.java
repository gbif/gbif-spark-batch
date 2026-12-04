package org.gbif.vsearch;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.List;
import org.junit.jupiter.api.Test;

class JobConfigTest {

  @Test
  void defaults() {
    JobConfig c =
        JobConfig.parse(
            new String[] {
              "--target-table",
              "prod_b.hits",
              "--udb",
              "hdfs:///refs/gbif_dna_taxonomy_annotation.udb"
            });
    assertEquals("iceberg.test.occurrence_dna_derived_data", c.sourceTable);
    assertEquals("gbif_dna_taxonomy_annotation.udb", c.udbVersion);
    assertEquals(16, c.partitions);
    assertEquals(24, c.threads);
    assertEquals(
        List.of(
            "--id",
            "0.9",
            "--query_cov",
            "0.5",
            "--n_mismatch",
            "--maxaccepts",
            "1000",
            "--maxrejects",
            "1000",
            "--maxhits",
            "100"),
        c.vsearchArgs);
  }

  @Test
  void rejectsReservedVsearchFlags() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            JobConfig.parse(
                new String[] {
                  "--target-table", "t", "--udb", "u", "--vsearch-args", "--id 0.97 --threads 8"
                }));
  }

  @Test
  void rejectsUnknownAndMissing() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            JobConfig.parse(
                new String[] {"--target-table", "t", "--udb", "u", "--partitons", "10"}));
    assertThrows(
        IllegalArgumentException.class, () -> JobConfig.parse(new String[] {"--udb", "u"}));
  }

  @Test
  void reservedFlagWithEqualsIsRejected() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            JobConfig.parse(
                new String[] {
                  "--target-table", "t", "--udb", "hdfs:///x.udb", "--vsearch-args", "--threads=8"
                }));
  }

  @Test
  void zeroPartitionsIsRejected() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            JobConfig.parse(
                new String[] {
                  "--target-table", "t", "--udb", "hdfs:///x.udb", "--partitions", "0"
                }));
  }
}
