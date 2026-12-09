package org.gbif.vsearch;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Timestamp;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class UserOutParserTest {
  private final Timestamp ts = new Timestamp(0);

  @Test
  void parsesHitsAndRanksPerQueryEvenWhenInterleaved() {
    UserOutParser p = new UserOutParser("udb1", "2.30.0", ts);
    Hit a1 = p.parse("q1\tref9;tax=k:Fungi\t100.0\t250\t0\t0\t100.0\t83.3\t1\t250\t11\t260");
    Hit b1 = p.parse("q2\tref3\t100.0\t200\t0\t0\t80.0\t100.0\t1\t200\t1\t200");
    Hit a2 = p.parse("q1\tref7\t100.0\t240\t0\t0\t96.0\t100.0\t5\t244\t1\t240");

    assertEquals("q1", a1.getNucleotideSequenceID());
    assertEquals("ref9;tax=k:Fungi", a1.getTarget());
    assertEquals(1, a1.getHitRank());
    assertEquals(100.0, a1.getIdentity());
    assertEquals(250, a1.getAlnLen());
    assertEquals(83.3, a1.getTcov());
    assertEquals(260, a1.getTihi());
    assertEquals("udb1", a1.getUdbVersion());
    assertEquals("2.30.0", a1.getVsearchVersion());
    assertEquals(ts, a1.getRunTs());

    assertEquals(1, b1.getHitRank());
    assertEquals(2, a2.getHitRank());
    assertEquals(2, p.queriesSeen());
    assertNull(a1.getKingdom()); // not in the reference header format
    assertEquals(3, p.malformedTargets());
  }

  @Test
  void splitsReferenceHeader() {
    UserOutParser p = new UserOutParser("udb1", "v", ts);
    Hit h =
        p.parse(
            "q1\t" + TargetHeaderTest.LABEL + "\t99.0\t250\t1\t0\t100.0\t100.0\t1\t250\t1\t250");
    assertEquals(TargetHeaderTest.LABEL, h.getTarget());
    assertEquals("Amanita muscaria", h.getSpecies());
    assertEquals(0, p.malformedTargets());
  }

  @Test
  void noHitKeepsQueryWithNullFields() {
    UserOutParser p = new UserOutParser("udb1", "v", ts);
    Hit h = p.parse("q3\t*\t0.0\t0\t0\t0\t0.0\t0.0\t0\t0\t0\t0");
    assertEquals("q3", h.getNucleotideSequenceID());
    assertNull(h.getTarget());
    assertNull(h.getHitRank());
    assertNull(h.getIdentity());
    assertEquals(1, p.queriesSeen());
  }

  @Test
  void rejectsMalformedLine() {
    UserOutParser p = new UserOutParser("udb1", "v", ts);
    assertThrows(IllegalStateException.class, () -> p.parse("q1\tref\t100.0"));
  }

  @Test
  void bestIdentitiesPerQuery(@TempDir Path dir) throws Exception {
    Path f = dir.resolve("hits.tsv");
    Files.writeString(
        f,
        String.join(
            "\n",
            "q1\tr1\t95.0\t250\t0\t0\t100.0\t100.0\t1\t250\t1\t250",
            "q2\tr2\t91.5\t250\t0\t0\t100.0\t100.0\t1\t250\t1\t250",
            "q1\tr3\t99.2\t250\t0\t0\t100.0\t100.0\t1\t250\t1\t250",
            "",
            "q3\t*\t0.0\t0\t0\t0\t0.0\t0.0\t0\t0\t0\t0",
            ""));
    assertEquals(Map.of("q1", 99.2, "q2", 91.5), UserOutParser.bestIdentities(f));
  }
}
