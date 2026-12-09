package org.gbif.vsearch;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.apache.spark.TaskContext;
import org.apache.spark.sql.Row;
import org.apache.spark.util.TaskCompletionListener;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Runs vsearch over one Spark partition and returns the parsed hits. */
final class VsearchRunner {
  private static final Logger LOG = LoggerFactory.getLogger(VsearchRunner.class);
  private static final long HEARTBEAT_MINUTES = 5;

  private VsearchRunner() {}

  static Iterator<Hit> runPartition(
      Iterator<Row> rows, JobConfig cfg, SerializableHadoopConf hadoopConf) throws Exception {
    if (!rows.hasNext()) {
      return Collections.emptyIterator(); // don't pay the index load for an empty partition
    }

    Path base = cfg.resolveLocalDir();
    Path vsearch = VsearchBinary.ensureExtracted(base);
    String vsearchVersion = VsearchBinary.version(vsearch);
    Path udb = UdbStager.ensureLocal(hadoopConf.get(), cfg.udbPath, cfg.udbVersion, base);

    TaskContext tc = TaskContext.get();
    String name =
        tc == null
            ? "local-" + UUID.randomUUID()
            : "p" + tc.partitionId() + "-a" + tc.taskAttemptId();
    Path work = Files.createDirectories(base.resolve("vsearch-work").resolve(name));
    if (tc != null) {
      tc.addTaskCompletionListener((TaskCompletionListener) ctx -> deleteQuietly(work));
    }

    Path fasta = work.resolve("query.fa");
    Path out = work.resolve("hits.tsv");
    Path stdout = work.resolve("vsearch.stdout");
    Path stderr = work.resolve("vsearch.stderr");
    long nQueries = writeFasta(rows, fasta);

    List<String> cmd =
        new ArrayList<>(
            List.of(
                vsearch.toString(),
                "--usearch_global",
                fasta.toString(),
                "--db",
                udb.toString(),
                "--threads",
                String.valueOf(cfg.threads),
                "--userout",
                out.toString(),
                "--userfields",
                UserOutParser.USERFIELDS,
                "--output_no_hits"));
    cmd.addAll(cfg.vsearchArgs);
    LOG.info(
        "Partition {}: running vsearch {} on {} sequences: {}",
        name,
        vsearchVersion,
        nQueries,
        cmd);

    long start = System.currentTimeMillis();
    Process p =
        new ProcessBuilder(cmd)
            .directory(work.toFile())
            .redirectOutput(stdout.toFile())
            .redirectError(stderr.toFile())
            .start();

    ScheduledExecutorService heartbeat =
        Executors.newSingleThreadScheduledExecutor(
            r -> {
              Thread t = new Thread(r, "vsearch-heartbeat-" + name);
              t.setDaemon(true);
              return t;
            });
    heartbeat.scheduleAtFixedRate(
        () ->
            LOG.info(
                "Partition {}: vsearch running {} min, output {} MB",
                name,
                (System.currentTimeMillis() - start) / 60000,
                sizeMb(out)),
        HEARTBEAT_MINUTES,
        HEARTBEAT_MINUTES,
        TimeUnit.MINUTES);

    int exit;
    try {
      exit = p.waitFor();
    } catch (InterruptedException e) {
      // task killed (e.g. job cancelled): don't leave a 30GB process behind
      p.destroyForcibly();
      Thread.currentThread().interrupt();
      throw e;
    } finally {
      heartbeat.shutdownNow();
    }
    if (exit != 0) {
      throw new IllegalStateException(
          "vsearch exited with code "
              + exit
              + " on partition "
              + name
              + ". stderr tail:\n"
              + tail(stderr, 40));
    }
    LOG.info(
        "Partition {}: vsearch finished in {} min, output {} MB",
        name,
        (System.currentTimeMillis() - start) / 60000,
        sizeMb(out));

    // vsearch writes hits from several threads, so find each query's best identity in a first pass
    // over the local file rather than relying on output order. One entry per query in the
    // partition.
    Map<String, Double> best =
        cfg.maxIdentityDrop == null ? null : UserOutParser.bestIdentities(out);

    UserOutParser parser = new UserOutParser(cfg.udbVersion, vsearchVersion, cfg.runTs);
    BufferedReader reader = Files.newBufferedReader(out, StandardCharsets.UTF_8);
    if (tc != null) {
      // completion listeners run in reverse registration order: this closes the reader before the
      // dir is deleted
      tc.addTaskCompletionListener((TaskCompletionListener) ctx -> closeQuietly(reader));
    }
    return new HitIterator(reader, parser, nQueries, name, best, cfg.maxIdentityDrop);
  }

  private static long writeFasta(Iterator<Row> rows, Path fasta) throws IOException {
    long n = 0;
    try (BufferedWriter w = Files.newBufferedWriter(fasta, StandardCharsets.UTF_8)) {
      while (rows.hasNext()) {
        Row r = rows.next();
        String id = r.getString(0);
        String seq = r.getString(1);
        // The source query filters these out. Skipping them here would leave the ID unannotated and
        // retried on every run without failing, so treat it as a bug.
        if (id == null || seq == null || seq.isEmpty()) {
          throw new IllegalStateException("Null or empty ID/sequence reached vsearch: " + id);
        }
        if (id.chars().anyMatch(Character::isWhitespace)) {
          throw new IllegalArgumentException(
              "nucleotideSequenceID contains whitespace, vsearch would truncate it: " + id);
        }
        w.write('>');
        w.write(id);
        w.write('\n');
        w.write(seq);
        w.write('\n');
        n++;
      }
    }
    return n;
  }

  /**
   * Streams parsed hits, dropping those more than maxIdentityDrop points below their query's best
   * (when best != null), and verifies that every input sequence appears in the output.
   */
  private static final class HitIterator implements Iterator<Hit> {
    private final BufferedReader reader;
    private final UserOutParser parser;
    private final long expectedQueries;
    private final String name;
    private final Map<String, Double> best;
    private final double maxDrop;
    private Hit next;
    private boolean done;

    HitIterator(
        BufferedReader reader,
        UserOutParser parser,
        long expectedQueries,
        String name,
        Map<String, Double> best,
        Double maxDrop) {
      this.reader = reader;
      this.parser = parser;
      this.expectedQueries = expectedQueries;
      this.name = name;
      this.best = best;
      this.maxDrop = maxDrop == null ? 0 : maxDrop;
    }

    private boolean keep(Hit h) {
      if (best == null || h.getIdentity() == null) return true; // filtering off, or a no-hit row
      // small tolerance: identities are printed with one decimal, so 97.3 - 4.0 must keep 93.3
      return h.getIdentity() >= best.get(h.getNucleotideSequenceID()) - maxDrop - 1e-9;
    }

    @Override
    public boolean hasNext() {
      if (next != null) return true;
      if (done) return false;
      try {
        String line;
        while ((line = reader.readLine()) != null) {
          if (line.isEmpty()) continue;
          Hit h = parser.parse(line); // parse every line so queriesSeen() counts all queries
          if (keep(h)) {
            next = h;
            return true;
          }
        }
        done = true;
        reader.close();
        if (parser.queriesSeen() != expectedQueries) {
          throw new IllegalStateException(
              "Partition "
                  + name
                  + ": vsearch reported "
                  + parser.queriesSeen()
                  + " queries but "
                  + expectedQueries
                  + " were submitted");
        }
        if (parser.malformedTargets() > 0) {
          LOG.warn(
              "Partition {}: {} hits had a target label without the {} expected header fields;"
                  + " their header columns are null",
              name,
              parser.malformedTargets(),
              TargetHeader.FIELDS.length);
        }
        return false;
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
    }

    @Override
    public Hit next() {
      if (!hasNext()) throw new NoSuchElementException();
      Hit h = next;
      next = null;
      return h;
    }
  }

  private static long sizeMb(Path p) {
    try {
      return Files.exists(p) ? Files.size(p) >> 20 : 0;
    } catch (IOException e) {
      return -1;
    }
  }

  private static String tail(Path p, int lines) {
    try {
      List<String> all = Files.readAllLines(p, StandardCharsets.UTF_8);
      return String.join("\n", all.subList(Math.max(0, all.size() - lines), all.size()));
    } catch (IOException e) {
      return "<could not read " + p + ": " + e.getMessage() + ">";
    }
  }

  private static void closeQuietly(BufferedReader r) {
    try {
      r.close();
    } catch (IOException ignored) {
      // best effort
    }
  }

  private static void deleteQuietly(Path dir) {
    try (Stream<Path> s = Files.walk(dir)) {
      s.sorted(Comparator.reverseOrder()).forEach(p -> p.toFile().delete());
    } catch (IOException e) {
      LOG.warn("Could not clean up {}", dir, e);
    }
  }
}
