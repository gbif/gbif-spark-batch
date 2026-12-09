# vsearch

This is experimental, largely coded by Claude. Proceed with that understanding.
Migrated from https://github.com/timrobertson100/spark-vsearch.

Main class: `org.gbif.vsearch.VsearchJob`

Runs [vsearch](https://github.com/torognes/vsearch) inside Spark executors. Spark handles only the
parallelism, retries and Iceberg I/O; vsearch does the work, one multi-threaded process per executor.

```
iceberg.test.occurrence_dna_derived_data (nucleotideSequenceID, sequence)
  → left-anti-join rows already annotated with this --udb-version   (incremental reruns)
  → repartition(--partitions)
  → per partition: stage UDB from HDFS (once per executor) → write FASTA → vsearch --usearch_global → parse
  → append to Iceberg table (Parquet), partitioned by udbVersion
```

## Build

```bash
mvn package
```

The Maven build downloads the Linux x86_64 (ubi7, old glibc) vsearch release from GitHub, verifies its SHA-256 and
bundles it in the jar at `/vsearch/vsearch`. To change the version, update `vsearch.version` and `vsearch.sha256`
in `pom.xml` (checksums are in the release's `SHA256SUMS`, see https://github.com/torognes/vsearch/releases).

## Run

The job runs on Kubernetes as a Stackable `SparkApplication` defined in `k8s/vsearch/manifest-test.yaml` and
`k8s/vsearch/manifest-prod.yaml`. `k8s/vsearch/run-test.sh` (or `run-prod.sh`) builds the shaded jar, copies it to
`hdfs:///tmp/gbif-spark-batch-shaded.jar` and (re)applies the manifest:

```bash
k8s/vsearch/run-test.sh
```

Job arguments go in the manifest's `args` list. For a trial run, add for example `--limit 50000` and
`--partitions 2`.

Key settings: `spark.executor.cores = --threads` (e.g. 16). The vsearch stage asks for `--threads` CPUs per task
(stage-level scheduling), so it runs one vsearch process per executor using all its cores; every other stage
uses `spark.task.cpus=1` and runs one task per core. vsearch's memory is native, so it goes in `spark.executor.memoryOverhead`, not the JVM heap: about the UDB size
plus headroom (roughly 30GB for the 20GB UDB). The pod memory limit must cover heap plus overhead.

## Output table

| column | notes |
|---|---|
| nucleotideSequenceID | from the source table |
| hitRank | 1..maxhits in vsearch's reported order, before `--max-identity-drop` filtering (so kept ranks may have gaps); null when no hit |
| target | reference label from the UDB; null when no hit |
| identity, alnLen, mismatches, gapOpens, qcov, tcov, qilo, qihi, tilo, tihi | vsearch userfields `id, alnlen, mism, opens, qcov, tcov, qilo, qihi, tilo, tihi` |
| udbVersion, vsearchVersion, runTs | provenance |
| ID, accessionNumber, scientificName, decimalLatitude, decimalLongitude, typeStatus, catalogueNumber, identifiedBy, taxonRank, country, locality, basisOfRecord, higherClassification, dataset, targetGene, domain, kingdom, phylum, class, order, family, genus, species | `target` split on `\|` into the [reference header fields](https://github.com/gbif/sequence-annotation-db-build#header-format). Coordinates are DOUBLE, the rest STRING; empty values are null. All null when no hit, or when the label does not have exactly 23 fields (logged per partition). `class` and `order` are reserved words: quote them with backticks in SQL |

The job adds any missing header columns to an existing table; rows written before that keep null there. To
fill them, use `split(target, '\\|')` in an `UPDATE`, or rerun with a new `--udb-version`.

Every submitted sequence appears at least once (`--output_no_hits`); each task checks this and fails if
not, so a partial vsearch run cannot be committed.

## Arguments

| arg | default |
|---|---|
| `--target-table` | required |
| `--udb` | required, HDFS path to the `.udb` |
| `--udb-version` | UDB file name. Put a date/version in it: reruns skip sequences already done for this value, so use a new value whenever the UDB, `--vsearch-args`, `--max-identity-drop` or vsearch version change |
| `--source-table` | `iceberg.test.occurrence_dna_derived_data` |
| `--exclude-datasets` | `040c5662-da76-4782-a48e-cdea1892d14c`. Comma separated dataset keys to skip; `none` excludes none (an empty value also works from a shell, but not from Airflow). Rows with a null `datasetKey` are always kept |
| `--partitions` | 16 |
| `--threads` | 24 |
| `--vsearch-args` | `--id 0.9 --query_cov 0.5 --n_mismatch --maxaccepts 1000 --maxrejects 1000 --maxhits 100` |
| `--max-identity-drop` | `4`. Drop hits whose identity is more than this many percentage points below the best hit for the same sequence (e.g. best 99.2 keeps hits ≥ 95.2). `none` keeps every hit vsearch reports. Applied per partition on the executor, before writing |
| `--local-dir` | first entry of `SPARK_LOCAL_DIRS` on the executor |
| `--limit` | none |
