package org.gbif.vsearch;

/**
 * Splits a reference FASTA header (vsearch's target label) into its fields. The reference database
 * uses 23 pipe-separated fields, see
 * https://github.com/gbif/sequence-annotation-db-build#header-format. Empty fields become null.
 */
final class TargetHeader {
  /** Header fields in order; these are also the column names in the target table. */
  static final String[] FIELDS = {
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

  private TargetHeader() {}

  /** SQL type of a header column. */
  static String sqlType(String field) {
    return field.equals("decimalLatitude") || field.equals("decimalLongitude")
        ? "DOUBLE"
        : "STRING";
  }

  /**
   * Fills the header columns of {@code h} from {@code target}. A label that does not have exactly
   * {@link #FIELDS} fields (e.g. from an older UDB) leaves them null; the raw label is kept in
   * {@code target} either way.
   *
   * @return whether the label had the expected format
   */
  static boolean apply(String target, Hit h) {
    String[] f = target.split("\\|", -1);
    if (f.length != FIELDS.length) {
      return false;
    }
    h.setID(str(f[0]));
    h.setAccessionNumber(str(f[1]));
    h.setScientificName(str(f[2]));
    h.setDecimalLatitude(dbl(f[3]));
    h.setDecimalLongitude(dbl(f[4]));
    h.setTypeStatus(str(f[5]));
    h.setCatalogueNumber(str(f[6]));
    h.setIdentifiedBy(str(f[7]));
    h.setTaxonRank(str(f[8]));
    h.setCountry(str(f[9]));
    h.setLocality(str(f[10]));
    h.setBasisOfRecord(str(f[11]));
    h.setHigherClassification(str(f[12]));
    h.setDataset(str(f[13]));
    h.setTargetGene(str(f[14]));
    h.setDomain(str(f[15]));
    h.setKingdom(str(f[16]));
    h.setPhylum(str(f[17]));
    h.setClass_(str(f[18]));
    h.setOrder(str(f[19]));
    h.setFamily(str(f[20]));
    h.setGenus(str(f[21]));
    h.setSpecies(str(f[22]));
    return true;
  }

  private static String str(String s) {
    s = s.trim();
    return s.isEmpty() ? null : s;
  }

  /** Coordinates that are empty or not a number become null rather than failing the job. */
  private static Double dbl(String s) {
    s = s.trim();
    if (s.isEmpty()) return null;
    try {
      double d = Double.parseDouble(s);
      return Double.isFinite(d) ? d : null;
    } catch (NumberFormatException e) {
      return null;
    }
  }
}
