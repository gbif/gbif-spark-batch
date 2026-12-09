package org.gbif.vsearch;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.beans.Introspector;
import java.beans.PropertyDescriptor;
import java.util.Arrays;
import java.util.Set;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

class TargetHeaderTest {
  static final String LABEL =
      "BOLD123|MN123456|Amanita muscaria|55.68|12.57|holotype|CAT-1|J. Smith|species|Denmark|"
          + "Copenhagen|PreservedSpecimen|Fungi;Basidiomycota|bold|ITS|Eukaryota|Fungi|"
          + "Basidiomycota|Agaricomycetes|Agaricales|Amanitaceae|Amanita|Amanita muscaria";

  @Test
  void splitsAllFields() {
    Hit h = new Hit();
    assertTrue(TargetHeader.apply(LABEL, h));
    assertEquals("BOLD123", h.getID());
    assertEquals("MN123456", h.getAccessionNumber());
    assertEquals("Amanita muscaria", h.getScientificName());
    assertEquals(55.68, h.getDecimalLatitude());
    assertEquals(12.57, h.getDecimalLongitude());
    assertEquals("holotype", h.getTypeStatus());
    assertEquals("CAT-1", h.getCatalogueNumber());
    assertEquals("J. Smith", h.getIdentifiedBy());
    assertEquals("species", h.getTaxonRank());
    assertEquals("Denmark", h.getCountry());
    assertEquals("Copenhagen", h.getLocality());
    assertEquals("PreservedSpecimen", h.getBasisOfRecord());
    assertEquals("Fungi;Basidiomycota", h.getHigherClassification());
    assertEquals("bold", h.getDataset());
    assertEquals("ITS", h.getTargetGene());
    assertEquals("Eukaryota", h.getDomain());
    assertEquals("Fungi", h.getKingdom());
    assertEquals("Basidiomycota", h.getPhylum());
    assertEquals("Agaricomycetes", h.getClass_());
    assertEquals("Agaricales", h.getOrder());
    assertEquals("Amanitaceae", h.getFamily());
    assertEquals("Amanita", h.getGenus());
    assertEquals("Amanita muscaria", h.getSpecies());
  }

  @Test
  void emptyAndBadValuesBecomeNull() {
    Hit h = new Hit();
    assertTrue(TargetHeader.apply("X1|||abc|||||||||||||||||||", h));
    assertEquals("X1", h.getID());
    assertNull(h.getAccessionNumber());
    assertNull(h.getDecimalLatitude());
    assertNull(h.getDecimalLongitude());
    assertNull(h.getSpecies());
  }

  @Test
  void wrongFieldCountLeavesColumnsNull() {
    Hit h = new Hit();
    assertFalse(TargetHeader.apply("ref9;tax=k:Fungi", h));
    assertNull(h.getID());
    assertNull(h.getKingdom());
  }

  /** Every column must map to a bean property, or Spark's bean encoder silently drops it. */
  @Test
  void everyColumnHasABeanProperty() throws Exception {
    Set<String> props =
        Arrays.stream(Introspector.getBeanInfo(Hit.class).getPropertyDescriptors())
            .filter(p -> p.getReadMethod() != null && p.getWriteMethod() != null)
            .map(PropertyDescriptor::getName)
            .collect(Collectors.toSet());
    for (String c : Hit.COLUMNS) {
      assertTrue(props.contains(Hit.beanProperty(c)), "no bean property for column " + c);
    }
  }

  @Test
  void ddlQuotesReservedNames() {
    assertEquals(
        "`class` STRING, `order` STRING, `decimalLatitude` DOUBLE",
        VsearchJob.headerColumnsDdl(Arrays.asList("class", "order", "decimalLatitude")));
  }
}
