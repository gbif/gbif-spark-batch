package org.gbif.vsearch;

import static org.apache.spark.sql.functions.col;

import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.resource.ResourceProfile;
import org.apache.spark.resource.ResourceProfileBuilder;
import org.apache.spark.resource.TaskResourceRequests;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Reads sequences from Iceberg, skips those already annotated with this UDB version, runs vsearch
 * on each partition and appends the hits to an Iceberg table. Only the vsearch stage takes all of
 * an executor's cores per task (stage-level scheduling); other stages run with spark.task.cpus=1.
 *
 * <pre>
 * --target-table  prod_b.sequence_taxonomy_hits   (required)
 * --udb           hdfs:///path/gbif_dna_taxonomy_annotation.udb   (required)
 * --udb-version   label stored with each row (default: UDB file name)
 * --source-table  default iceberg.test.occurrence_dna_derived_data (needs nucleotideSequenceID, sequence, datasetKey)
 * --exclude-datasets  comma separated dataset keys to skip (default 040c5662-da76-4782-a48e-cdea1892d14c;
 *                 "none" for none). Rows with a null datasetKey are always kept.
 * --partitions    default 16
 * --threads       default 24 (should equal spark.executor.cores)
 * --vsearch-args  default "--id 0.9 --query_cov 0.5 --n_mismatch --maxaccepts 1000 --maxrejects 1000 --maxhits 100"
 * --max-identity-drop  default 4: drop hits more than this many identity percentage points below
 *                 the query's best hit; "none" keeps all
 * --local-dir     default first entry of SPARK_LOCAL_DIRS on the executor
 * --limit         process only N sequences (trial runs)
 * </pre>
 */
public final class VsearchJob {
  private static final Logger LOG = LoggerFactory.getLogger(VsearchJob.class);

  private VsearchJob() {}

  public static void main(String[] args) throws Exception {
    JobConfig cfg = JobConfig.parse(args);
    LOG.info("Starting with {}", cfg);

    SparkSession spark = SparkSession.builder().appName("spark-vsearch").getOrCreate();
    checkExecutorCores(spark, cfg);

    createOrUpgradeTable(spark, cfg.targetTable);

    // One row per ID: the same ID can occur with differently formatted raw sequences, and a
    // repeated ID would reach vsearch twice (failing the per-partition query count check) or be
    // written twice. min() rather than first() so the choice is deterministic across the count,
    // the write and any task retries.
    Dataset<Row> source =
        spark.sql(
            String.format(
                "SELECT nucleotideSequenceID, min(sequence) AS sequence "
                    + "FROM %s "
                    + "WHERE %s "
                    + "AND nucleotideSequenceID IS NOT NULL AND sequence IS NOT NULL AND sequence <> '' "
                    + "GROUP BY nucleotideSequenceID",
                cfg.sourceTable, cfg.datasetFilterSql()));

    Dataset<Row> done =
        spark
            .table(cfg.targetTable)
            .where(col("udbVersion").equalTo(cfg.udbVersion))
            .select("nucleotideSequenceID")
            .distinct();
    Dataset<Row> todo =
        source.join(
            done,
            source.col("nucleotideSequenceID").equalTo(done.col("nucleotideSequenceID")),
            "left_anti");
    if (cfg.limit > 0) {
      todo = todo.limit((int) Math.min(cfg.limit, Integer.MAX_VALUE));
    }

    long n = todo.count();
    LOG.info("{} sequences to process against UDB version {}", n, cfg.udbVersion);
    if (n == 0) {
      spark.stop();
      return;
    }

    SerializableHadoopConf hadoopConf =
        new SerializableHadoopConf(spark.sparkContext().hadoopConfiguration());

    // Stage-level scheduling: only the vsearch stage asks for cfg.threads CPUs per task, giving one
    // vsearch process per executor. All other stages (scan, group by, anti-join, count) use the
    // default spark.task.cpus=1 and run one task per core.
    ResourceProfile vsearchProfile =
        new ResourceProfileBuilder().require(new TaskResourceRequests().cpus(cfg.threads)).build();
    JavaRDD<Hit> hitRdd =
        todo.repartition(cfg.partitions)
            .toJavaRDD()
            .withResources(vsearchProfile)
            .mapPartitions(rows -> VsearchRunner.runPartition(rows, cfg, hadoopConf));
    Dataset<Hit> hits = spark.createDataset(hitRdd.rdd(), Encoders.bean(Hit.class));

    Column[] cols =
        Arrays.stream(Hit.COLUMNS).map(c -> col(Hit.beanProperty(c)).as(c)).toArray(Column[]::new);
    hits.select(cols).writeTo(cfg.targetTable).append();
    LOG.info("Done: appended results for {} sequences to {}", n, cfg.targetTable);
    spark.stop();
  }

  private static final String BASE_COLUMNS_DDL =
      "nucleotideSequenceID STRING, hitRank INT, target STRING, identity DOUBLE,"
          + " alnLen INT, mismatches INT, gapOpens INT, qcov DOUBLE, tcov DOUBLE,"
          + " qilo INT, qihi INT, tilo INT, tihi INT,"
          + " udbVersion STRING, vsearchVersion STRING, runTs TIMESTAMP";

  /**
   * DDL for the reference header columns; names are quoted because "class" and "order" are
   * reserved.
   */
  static String headerColumnsDdl(Collection<String> fields) {
    return fields.stream()
        .map(f -> "`" + f + "` " + TargetHeader.sqlType(f))
        .collect(Collectors.joining(", "));
  }

  /**
   * Creates the target table, or adds the reference header columns to one created before they
   * existed (rows written earlier keep null there).
   */
  private static void createOrUpgradeTable(SparkSession spark, String table) {
    List<String> header = Arrays.asList(TargetHeader.FIELDS);
    spark.sql(
        String.format(
            "CREATE TABLE IF NOT EXISTS %s (%s, %s)"
                + " USING iceberg PARTITIONED BY (udbVersion)"
                + " TBLPROPERTIES ('write.format.default'='parquet')",
            table, BASE_COLUMNS_DDL, headerColumnsDdl(header)));

    Set<String> existing =
        Arrays.stream(spark.table(table).schema().fieldNames())
            .map(n -> n.toLowerCase(Locale.ROOT))
            .collect(Collectors.toSet());
    List<String> missing =
        header.stream()
            .filter(f -> !existing.contains(f.toLowerCase(Locale.ROOT)))
            .collect(Collectors.toList());
    if (!missing.isEmpty()) {
      LOG.info("Adding columns {} to {}", missing, table);
      spark.sql(String.format("ALTER TABLE %s ADD COLUMNS (%s)", table, headerColumnsDdl(missing)));
    }
  }

  /**
   * The vsearch stage asks for --threads CPUs per task. With fewer executor cores it could never be
   * scheduled and the job would wait forever, so fail fast instead.
   */
  private static void checkExecutorCores(SparkSession spark, JobConfig cfg) {
    int executorCores = Integer.parseInt(spark.conf().get("spark.executor.cores", "1"));
    if (executorCores < cfg.threads) {
      throw new IllegalArgumentException(
          "spark.executor.cores="
              + executorCores
              + " is less than vsearch --threads="
              + cfg.threads
              + "; the vsearch stage could never be scheduled");
    }
    if (executorCores > cfg.threads) {
      LOG.warn(
          "spark.executor.cores={} > --threads={}: other tasks may share executors with vsearch",
          executorCores,
          cfg.threads);
    }
  }
}
