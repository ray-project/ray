package io.ray.test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.commons.lang3.SystemUtils;
import org.testng.Assert;
import org.testng.SkipException;
import org.testng.annotations.Test;

public class NativeLibraryDirTest extends BaseTest {

  /** The driver must not load its native library from a dir that other users can write to. */
  @Test
  public void testDriverLoadsLibraryFromPrivateDir() throws IOException {
    if (!SystemUtils.IS_OS_LINUX) {
      throw new SkipException("This test needs /proc.");
    }
    Set<Path> libraries =
        Files.readAllLines(Paths.get("/proc/self/maps")).stream()
            .filter(line -> line.endsWith("/libcore_worker_library_java.so"))
            .map(line -> Paths.get(line.substring(line.indexOf('/'))))
            .collect(Collectors.toSet());
    Assert.assertEquals(libraries.size(), 1, libraries.toString());
    Path dir = libraries.iterator().next().getParent();
    Assert.assertEquals(
        PosixFilePermissions.toString(Files.getPosixFilePermissions(dir)), "rwx------");
    Assert.assertFalse(dir.startsWith("/tmp/ray"), dir.toString());
  }
}
