package org.gbif.vsearch;

import java.io.Serializable;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

/** Command line configuration, shipped to executors. */
public final class JobConfig implements Serializable {
  private static final long serialVersionUID = 1L;

  static final String DEFAULT_VSEARCH_ARGS =
      "--id 0.9 --query_cov 0.5 --n_mismatch --maxaccepts 1000 --maxrejects 1000 --maxhits 100";

  /** Flags the job sets itself; users may not override them through --vsearch-args. */
  static final Set<String> RESERVED_FLAGS =
      Set.of(
          "--usearch_global", "--db", "--threads", "--userout", "--userfields", "--output_no_hits");

  /**
   * Hits whose identity is more than this many percentage points below the query's best hit are
   * dropped before writing.
   */
  static final double DEFAULT_MAX_IDENTITY_DROP = 4.0;

  // BOL dataset
  static final String DEFAULT_EXCLUDE_DATASETS = "040c5662-da76-4782-a48e-cdea1892d14c";

  String sourceTable = "iceberg.test.occurrence_dna_derived_data";
  List<String> excludeDatasets = parseDatasetKeys(DEFAULT_EXCLUDE_DATASETS);
  String targetTable;
  String udbPath;
  String udbVersion;
  int partitions = 16;
  int threads = 24;
  List<String> vsearchArgs = split(DEFAULT_VSEARCH_ARGS);
  Double maxIdentityDrop = DEFAULT_MAX_IDENTITY_DROP; // null = keep every hit vsearch reports
  String localDir; // null = resolve on the executor
  long limit = -1; // > 0 for trial runs
  Timestamp runTs = new Timestamp(System.currentTimeMillis());

  static JobConfig parse(String[] args) {
    if (args.length % 2 != 0) {
      throw new IllegalArgumentException(
          "Arguments must be --key value pairs: " + Arrays.toString(args));
    }
    Map<String, String> m = new HashMap<>();
    for (int i = 0; i < args.length; i += 2) {
      m.put(args[i], args[i + 1]);
    }
    JobConfig c = new JobConfig();
    c.sourceTable = m.getOrDefault("--source-table", c.sourceTable);
    c.targetTable = require(m, "--target-table");
    c.udbPath = require(m, "--udb");
    c.udbVersion = m.getOrDefault("--udb-version", Paths.get(c.udbPath).getFileName().toString());
    c.partitions = Integer.parseInt(m.getOrDefault("--partitions", String.valueOf(c.partitions)));
    c.threads = Integer.parseInt(m.getOrDefault("--threads", String.valueOf(c.threads)));
    if (c.partitions < 1 || c.threads < 1) {
      throw new IllegalArgumentException("--partitions and --threads must be at least 1");
    }
    if (m.containsKey("--exclude-datasets")) {
      c.excludeDatasets = parseDatasetKeys(m.get("--exclude-datasets"));
    }
    if (m.containsKey("--max-identity-drop")) {
      c.maxIdentityDrop = parseIdentityDrop(m.get("--max-identity-drop"));
    }
    c.localDir = m.get("--local-dir");
    c.limit = Long.parseLong(m.getOrDefault("--limit", "-1"));
    if (m.containsKey("--vsearch-args")) {
      c.vsearchArgs = split(m.get("--vsearch-args"));
    }
    for (String a : c.vsearchArgs) {
      String flag = a.contains("=") ? a.substring(0, a.indexOf('=')) : a;
      if (RESERVED_FLAGS.contains(flag)) {
        throw new IllegalArgumentException(
            a + " is set by the job and cannot be passed in --vsearch-args");
      }
    }
    Set<String> known =
        Set.of(
            "--source-table",
            "--exclude-datasets",
            "--target-table",
            "--udb",
            "--udb-version",
            "--partitions",
            "--threads",
            "--local-dir",
            "--limit",
            "--vsearch-args",
            "--max-identity-drop");
    for (String k : m.keySet()) {
      if (!known.contains(k)) throw new IllegalArgumentException("Unknown argument " + k);
    }
    return c;
  }

  /**
   * SQL predicate dropping the excluded datasets while keeping rows with no datasetKey, or "TRUE"
   * when nothing is excluded. Keys are validated as UUIDs, so they are safe to inline.
   */
  String datasetFilterSql() {
    if (excludeDatasets.isEmpty()) return "TRUE";
    return excludeDatasets.stream()
        .map(k -> "'" + k + "'")
        .collect(Collectors.joining(", ", "(datasetKey IS NULL OR datasetKey NOT IN (", "))"));
  }

  /**
   * Comma separated dataset UUIDs. "none", blank, or a literal "" / '' (as passed by launchers that
   * don't go through a shell, e.g. Airflow) mean no exclusions.
   */
  static List<String> parseDatasetKeys(String s) {
    if (s == null) return Collections.emptyList();
    String v = s.trim();
    if (v.isEmpty() || v.equalsIgnoreCase("none") || v.equals("\"\"") || v.equals("''")) {
      return Collections.emptyList();
    }
    List<String> keys = new ArrayList<>();
    for (String k : s.split(",")) {
      String t = k.trim();
      if (t.isEmpty()) continue;
      try {
        keys.add(UUID.fromString(t).toString());
      } catch (IllegalArgumentException e) {
        throw new IllegalArgumentException("Invalid dataset key in --exclude-datasets: " + t, e);
      }
    }
    return keys;
  }

  /** Percentage points (e.g. "4" or "2.5"); "none" keeps all hits. */
  static Double parseIdentityDrop(String s) {
    String v = s == null ? "" : s.trim();
    if (v.equalsIgnoreCase("none")) return null;
    double d;
    try {
      d = Double.parseDouble(v);
    } catch (NumberFormatException e) {
      throw new IllegalArgumentException(
          "--max-identity-drop must be a number of percentage points or 'none': " + s, e);
    }
    if (!(d >= 0 && d <= 100)) {
      throw new IllegalArgumentException("--max-identity-drop must be between 0 and 100: " + s);
    }
    return d;
  }

  /** Called on the executor: Spark on K8s sets SPARK_LOCAL_DIRS to the pod's scratch volume(s). */
  Path resolveLocalDir() {
    if (localDir != null) return Paths.get(localDir);
    String env = System.getenv("SPARK_LOCAL_DIRS");
    if (env != null && !env.isBlank()) return Paths.get(env.split(",")[0].trim());
    return Paths.get(System.getProperty("java.io.tmpdir"));
  }

  private static String require(Map<String, String> m, String key) {
    String v = m.get(key);
    if (v == null || v.isBlank())
      throw new IllegalArgumentException("Missing required argument " + key);
    return v;
  }

  static List<String> split(String s) {
    if (s == null || s.isBlank()) return Collections.emptyList();
    return new ArrayList<>(Arrays.asList(s.trim().split("\\s+")));
  }

  @Override
  public String toString() {
    return "JobConfig{source="
        + sourceTable
        + ", excludeDatasets="
        + excludeDatasets
        + ", target="
        + targetTable
        + ", udb="
        + udbPath
        + ", udbVersion="
        + udbVersion
        + ", partitions="
        + partitions
        + ", threads="
        + threads
        + ", vsearchArgs="
        + vsearchArgs
        + ", maxIdentityDrop="
        + maxIdentityDrop
        + ", localDir="
        + localDir
        + ", limit="
        + limit
        + ", runTs="
        + runTs
        + "}";
  }
}
