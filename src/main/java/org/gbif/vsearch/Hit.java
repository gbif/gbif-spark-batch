package org.gbif.vsearch;

import java.io.Serializable;
import java.sql.Timestamp;

/**
 * One row of vsearch output. A query with no hit has a null target and null alignment fields, so
 * every processed sequence appears in the output at least once.
 */
public class Hit implements Serializable {
  private static final long serialVersionUID = 1L;

  /** Column order of the target table. */
  static final String[] COLUMNS = {
    "nucleotideSequenceID",
    "hitRank",
    "target",
    "identity",
    "alnLen",
    "mismatches",
    "gapOpens",
    "qcov",
    "tcov",
    "qilo",
    "qihi",
    "tilo",
    "tihi",
    "udbVersion",
    "vsearchVersion",
    "runTs"
  };

  private String nucleotideSequenceID;
  private Integer hitRank;
  private String target;
  private Double identity;
  private Integer alnLen;
  private Integer mismatches;
  private Integer gapOpens;
  private Double qcov;
  private Double tcov;
  private Integer qilo;
  private Integer qihi;
  private Integer tilo;
  private Integer tihi;
  private String udbVersion;
  private String vsearchVersion;
  private Timestamp runTs;

  public Hit() {}

  public String getNucleotideSequenceID() {
    return nucleotideSequenceID;
  }

  public void setNucleotideSequenceID(String v) {
    nucleotideSequenceID = v;
  }

  public Integer getHitRank() {
    return hitRank;
  }

  public void setHitRank(Integer v) {
    hitRank = v;
  }

  public String getTarget() {
    return target;
  }

  public void setTarget(String v) {
    target = v;
  }

  public Double getIdentity() {
    return identity;
  }

  public void setIdentity(Double v) {
    identity = v;
  }

  public Integer getAlnLen() {
    return alnLen;
  }

  public void setAlnLen(Integer v) {
    alnLen = v;
  }

  public Integer getMismatches() {
    return mismatches;
  }

  public void setMismatches(Integer v) {
    mismatches = v;
  }

  public Integer getGapOpens() {
    return gapOpens;
  }

  public void setGapOpens(Integer v) {
    gapOpens = v;
  }

  public Double getQcov() {
    return qcov;
  }

  public void setQcov(Double v) {
    qcov = v;
  }

  public Double getTcov() {
    return tcov;
  }

  public void setTcov(Double v) {
    tcov = v;
  }

  public Integer getQilo() {
    return qilo;
  }

  public void setQilo(Integer v) {
    qilo = v;
  }

  public Integer getQihi() {
    return qihi;
  }

  public void setQihi(Integer v) {
    qihi = v;
  }

  public Integer getTilo() {
    return tilo;
  }

  public void setTilo(Integer v) {
    tilo = v;
  }

  public Integer getTihi() {
    return tihi;
  }

  public void setTihi(Integer v) {
    tihi = v;
  }

  public String getUdbVersion() {
    return udbVersion;
  }

  public void setUdbVersion(String v) {
    udbVersion = v;
  }

  public String getVsearchVersion() {
    return vsearchVersion;
  }

  public void setVsearchVersion(String v) {
    vsearchVersion = v;
  }

  public Timestamp getRunTs() {
    return runTs;
  }

  public void setRunTs(Timestamp v) {
    runTs = v;
  }
}
