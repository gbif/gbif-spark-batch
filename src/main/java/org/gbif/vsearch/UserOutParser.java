package org.gbif.vsearch;

import java.io.BufferedReader;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Timestamp;
import java.util.HashMap;
import java.util.Map;

/**
 * Parses vsearch --userout lines produced with {@link #USERFIELDS}. Assigns hitRank per query in
 * the order vsearch reports hits, without assuming a query's hits are contiguous in the file (they
 * are written by multiple threads).
 */
final class UserOutParser {
  static final String USERFIELDS =
      "query+target+id+alnlen+mism+opens+qcov+tcov+qilo+qihi+tilo+tihi";
  private static final int N_FIELDS = 12;

  private final String udbVersion;
  private final String vsearchVersion;
  private final Timestamp runTs;
  private final Map<String, Integer> hitsPerQuery = new HashMap<>();
  private long malformedTargets;

  UserOutParser(String udbVersion, String vsearchVersion, Timestamp runTs) {
    this.udbVersion = udbVersion;
    this.vsearchVersion = vsearchVersion;
    this.runTs = runTs;
  }

  Hit parse(String line) {
    String[] f = line.split("\t", -1);
    if (f.length != N_FIELDS) {
      throw new IllegalStateException(
          "Expected " + N_FIELDS + " fields in vsearch output, got " + f.length + ": " + line);
    }
    Hit h = new Hit();
    h.setNucleotideSequenceID(f[0]);
    h.setUdbVersion(udbVersion);
    h.setVsearchVersion(vsearchVersion);
    h.setRunTs(runTs);

    boolean noHit = "*".equals(f[1]);
    int rank = hitsPerQuery.merge(f[0], noHit ? 0 : 1, Integer::sum);
    if (noHit) {
      return h; // target and alignment fields stay null
    }
    h.setHitRank(rank);
    h.setTarget(f[1]);
    if (!TargetHeader.apply(f[1], h)) {
      malformedTargets++;
    }
    h.setIdentity(Double.parseDouble(f[2]));
    h.setAlnLen(Integer.parseInt(f[3]));
    h.setMismatches(Integer.parseInt(f[4]));
    h.setGapOpens(Integer.parseInt(f[5]));
    h.setQcov(Double.parseDouble(f[6]));
    h.setTcov(Double.parseDouble(f[7]));
    h.setQilo(Integer.parseInt(f[8]));
    h.setQihi(Integer.parseInt(f[9]));
    h.setTilo(Integer.parseInt(f[10]));
    h.setTihi(Integer.parseInt(f[11]));
    return h;
  }

  /** Hits whose target label did not split into the expected header fields. */
  long malformedTargets() {
    return malformedTargets;
  }

  /**
   * Number of distinct queries seen so far (with --output_no_hits this must equal the input count).
   */
  int queriesSeen() {
    return hitsPerQuery.size();
  }

  /**
   * Best (highest) identity per query in a --userout file. Queries with no hit are absent. Used to
   * drop hits far below a query's best without assuming vsearch's output order.
   */
  static Map<String, Double> bestIdentities(Path userout) throws IOException {
    Map<String, Double> best = new HashMap<>();
    try (BufferedReader r = Files.newBufferedReader(userout, StandardCharsets.UTF_8)) {
      String line;
      while ((line = r.readLine()) != null) {
        if (line.isEmpty()) continue;
        int t1 = line.indexOf('\t');
        int t2 = t1 < 0 ? -1 : line.indexOf('\t', t1 + 1);
        int t3 = t2 < 0 ? -1 : line.indexOf('\t', t2 + 1);
        if (t3 < 0) continue; // malformed: the parser reports it on the second pass
        if (line.startsWith("*\t", t1 + 1)) continue; // no hit
        best.merge(
            line.substring(0, t1), Double.parseDouble(line.substring(t2 + 1, t3)), Math::max);
      }
    }
    return best;
  }
}
