package org.gbif.vsearch;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Copies the UDB from HDFS to executor-local disk once per executor JVM. Later tasks on the same
 * executor reuse the local copy (checked via a marker file and the file size).
 */
final class UdbStager {
  private static final Logger LOG = LoggerFactory.getLogger(UdbStager.class);
  private static final int BUFFER = 8 * 1024 * 1024;
  private static final long LOG_EVERY = 1024L * 1024 * 1024;

  private UdbStager() {}

  static synchronized Path ensureLocal(
      Configuration conf, String hdfsPath, String udbVersion, Path baseDir) throws IOException {
    org.apache.hadoop.fs.Path src = new org.apache.hadoop.fs.Path(hdfsPath);
    FileSystem fs = src.getFileSystem(conf);
    long expected = fs.getFileStatus(src).getLen();

    Path dir = baseDir.resolve("udb").resolve(udbVersion.replaceAll("[^A-Za-z0-9._-]", "_"));
    Path target = dir.resolve(src.getName());
    Path marker = dir.resolve(".complete");
    if (Files.exists(marker) && Files.exists(target) && Files.size(target) == expected) {
      LOG.info("Reusing local UDB {}", target);
      return target;
    }

    Files.createDirectories(dir);
    Files.deleteIfExists(marker);
    Path tmp = dir.resolve(src.getName() + ".part");
    LOG.info("Copying UDB {} ({} bytes) to {}", hdfsPath, expected, target);
    long start = System.currentTimeMillis();
    long copied = 0;
    long nextLog = LOG_EVERY;
    byte[] buf = new byte[BUFFER];
    try (InputStream in = fs.open(src, BUFFER);
        OutputStream out = Files.newOutputStream(tmp)) {
      int n;
      while ((n = in.read(buf)) > 0) {
        out.write(buf, 0, n);
        copied += n;
        if (copied >= nextLog) {
          LOG.info("UDB copy progress: {} / {} GB", copied >> 30, expected >> 30);
          nextLog += LOG_EVERY;
        }
      }
    }
    if (copied != expected) {
      throw new IOException("UDB copy incomplete: " + copied + " of " + expected + " bytes");
    }
    Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
    Files.createFile(marker);
    LOG.info("UDB copied in {} s", (System.currentTimeMillis() - start) / 1000);
    return target;
  }
}
