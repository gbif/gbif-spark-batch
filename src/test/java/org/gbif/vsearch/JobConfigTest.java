package org.gbif.vsearch;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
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
    assertEquals(
        "(datasetKey IS NULL OR datasetKey NOT IN ('040c5662-da76-4782-a48e-cdea1892d14c'))",
        c.datasetFilterSql());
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
    assertEquals(4.0, c.maxIdentityDrop);
  }

  @Test
  void maxIdentityDrop() {
    String[] base = {"--target-table", "t", "--udb", "hdfs:///x.udb", "--max-identity-drop"};
    assertEquals(2.0, JobConfig.parse(with(base, "2")).maxIdentityDrop);
    assertEquals(0.5, JobConfig.parse(with(base, " 0.5 ")).maxIdentityDrop);
    assertNull(JobConfig.parse(with(base, "none")).maxIdentityDrop);
    assertNull(JobConfig.parse(with(base, "NONE")).maxIdentityDrop);
    for (String bad : new String[] {"-1", "101", "abc", "", "NaN"}) {
      assertThrows(IllegalArgumentException.class, () -> JobConfig.parse(with(base, bad)), bad);
    }
  }

  private static String[] with(String[] base, String last) {
    String[] a = java.util.Arrays.copyOf(base, base.length + 1);
    a[base.length] = last;
    return a;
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

  @Test
  void excludeDatasets() {
    JobConfig c =
        JobConfig.parse(
            new String[] {
              "--target-table",
              "t",
              "--udb",
              "hdfs:///x.udb",
              "--exclude-datasets",
              " 040c5662-da76-4782-a48e-cdea1892d14c, 50c9509d-22c7-4a22-a47d-8c48425ef4a7 "
            });
    assertEquals(
        "(datasetKey IS NULL OR datasetKey NOT IN ('040c5662-da76-4782-a48e-cdea1892d14c',"
            + " '50c9509d-22c7-4a22-a47d-8c48425ef4a7'))",
        c.datasetFilterSql());

    JobConfig none =
        JobConfig.parse(
            new String[] {
              "--target-table", "t", "--udb", "hdfs:///x.udb", "--exclude-datasets", ""
            });
    assertEquals("TRUE", none.datasetFilterSql());
    for (String v : new String[] {"none", "NONE", "\"\"", "''"}) {
      JobConfig c2 =
          JobConfig.parse(
              new String[] {
                "--target-table", "t", "--udb", "hdfs:///x.udb", "--exclude-datasets", v
              });
      assertEquals("TRUE", c2.datasetFilterSql(), v);
    }

    assertThrows(
        IllegalArgumentException.class,
        () ->
            JobConfig.parse(
                new String[] {
                  "--target-table", "t", "--udb", "u", "--exclude-datasets", "x') OR ('1'='1"
                }));
  }
}
