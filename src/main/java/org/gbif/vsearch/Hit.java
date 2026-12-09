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
    "runTs",
    // reference FASTA header fields, see TargetHeader
    "ID",
    "accessionNumber",
    "scientificName",
    "decimalLatitude",
    "decimalLongitude",
    "typeStatus",
    "catalogueNumber",
    "identifiedBy",
    "taxonRank",
    "country",
    "locality",
    "basisOfRecord",
    "higherClassification",
    "dataset",
    "targetGene",
    "domain",
    "kingdom",
    "phylum",
    "class",
    "order",
    "family",
    "genus",
    "species"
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
  private String id;
  private String accessionNumber;
  private String scientificName;
  private Double decimalLatitude;
  private Double decimalLongitude;
  private String typeStatus;
  private String catalogueNumber;
  private String identifiedBy;
  private String taxonRank;
  private String country;
  private String locality;
  private String basisOfRecord;
  private String higherClassification;
  private String dataset;
  private String targetGene;
  private String domain;
  private String kingdom;
  private String phylum;
  private String clazz;
  private String order;
  private String family;
  private String genus;
  private String species;

  public Hit() {}

  /**
   * Bean property holding a column. "class" cannot be a bean property (it clashes with getClass()),
   * so that column is stored as "class_".
   */
  static String beanProperty(String column) {
    return column.equals("class") ? "class_" : column;
  }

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

  public String getID() {
    return id;
  }

  public void setID(String v) {
    id = v;
  }

  public String getAccessionNumber() {
    return accessionNumber;
  }

  public void setAccessionNumber(String v) {
    accessionNumber = v;
  }

  public String getScientificName() {
    return scientificName;
  }

  public void setScientificName(String v) {
    scientificName = v;
  }

  public Double getDecimalLatitude() {
    return decimalLatitude;
  }

  public void setDecimalLatitude(Double v) {
    decimalLatitude = v;
  }

  public Double getDecimalLongitude() {
    return decimalLongitude;
  }

  public void setDecimalLongitude(Double v) {
    decimalLongitude = v;
  }

  public String getTypeStatus() {
    return typeStatus;
  }

  public void setTypeStatus(String v) {
    typeStatus = v;
  }

  public String getCatalogueNumber() {
    return catalogueNumber;
  }

  public void setCatalogueNumber(String v) {
    catalogueNumber = v;
  }

  public String getIdentifiedBy() {
    return identifiedBy;
  }

  public void setIdentifiedBy(String v) {
    identifiedBy = v;
  }

  public String getTaxonRank() {
    return taxonRank;
  }

  public void setTaxonRank(String v) {
    taxonRank = v;
  }

  public String getCountry() {
    return country;
  }

  public void setCountry(String v) {
    country = v;
  }

  public String getLocality() {
    return locality;
  }

  public void setLocality(String v) {
    locality = v;
  }

  public String getBasisOfRecord() {
    return basisOfRecord;
  }

  public void setBasisOfRecord(String v) {
    basisOfRecord = v;
  }

  public String getHigherClassification() {
    return higherClassification;
  }

  public void setHigherClassification(String v) {
    higherClassification = v;
  }

  public String getDataset() {
    return dataset;
  }

  public void setDataset(String v) {
    dataset = v;
  }

  public String getTargetGene() {
    return targetGene;
  }

  public void setTargetGene(String v) {
    targetGene = v;
  }

  public String getDomain() {
    return domain;
  }

  public void setDomain(String v) {
    domain = v;
  }

  public String getKingdom() {
    return kingdom;
  }

  public void setKingdom(String v) {
    kingdom = v;
  }

  public String getPhylum() {
    return phylum;
  }

  public void setPhylum(String v) {
    phylum = v;
  }

  public String getClass_() {
    return clazz;
  }

  public void setClass_(String v) {
    clazz = v;
  }

  public String getOrder() {
    return order;
  }

  public void setOrder(String v) {
    order = v;
  }

  public String getFamily() {
    return family;
  }

  public void setFamily(String v) {
    family = v;
  }

  public String getGenus() {
    return genus;
  }

  public void setGenus(String v) {
    genus = v;
  }

  public String getSpecies() {
    return species;
  }

  public void setSpecies(String v) {
    species = v;
  }
}
