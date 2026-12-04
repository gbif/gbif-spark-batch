package org.gbif.vsearch;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Extracts the vsearch binary bundled in the jar (downloaded by the Maven build, see pom.xml) once
 * per JVM.
 */
final class VsearchBinary {
  static final String RESOURCE = "/vsearch/vsearch";
  private static final Pattern VERSION = Pattern.compile("vsearch v?(\\S+?),");

  private static Path binary;
  private static String version;

  private VsearchBinary() {}

  static synchronized Path ensureExtracted(Path baseDir) throws IOException {
    if (binary != null && Files.isExecutable(binary)) return binary;
    Path dir = Files.createDirectories(baseDir.resolve("bin"));
    Path target = dir.resolve("vsearch");
    try (InputStream in = VsearchBinary.class.getResourceAsStream(RESOURCE)) {
      if (in == null) {
        throw new IllegalStateException(
            "vsearch binary not found in jar at "
                + RESOURCE
                + " - check the vsearch.* properties in pom.xml");
      }
      Path tmp = Files.createTempFile(dir, "vsearch", ".tmp");
      Files.copy(in, tmp, StandardCopyOption.REPLACE_EXISTING);
      if (!tmp.toFile().setExecutable(true))
        throw new IOException("Cannot make " + tmp + " executable");
      Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
    }
    binary = target;
    return binary;
  }

  /** e.g. "2.30.0_linux_x86_64" parsed from `vsearch --version`. */
  static synchronized String version(Path vsearch) throws IOException, InterruptedException {
    if (version != null) return version;
    Process p =
        new ProcessBuilder(vsearch.toString(), "--version").redirectErrorStream(true).start();
    String out = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
    if (!p.waitFor(60, TimeUnit.SECONDS) || p.exitValue() != 0) {
      throw new IOException("`vsearch --version` failed: " + out);
    }
    Matcher m = VERSION.matcher(out);
    version = m.find() ? m.group(1) : out.lines().findFirst().orElse("unknown").trim();
    return version;
  }
}
