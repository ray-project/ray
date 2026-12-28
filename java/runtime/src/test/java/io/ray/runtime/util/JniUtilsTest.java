package io.ray.runtime.util;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.attribute.PosixFilePermissions;
import org.testng.Assert;
import org.testng.annotations.Test;

public class JniUtilsTest {

  @Test
  public void testDefaultDestDirIsPrivate() throws IOException {
    Path dir = Paths.get(JniUtils.getDefaultDestDir());

    // Other users must not be able to plant a library in the dir.
    Assert.assertEquals(
        PosixFilePermissions.toString(Files.getPosixFilePermissions(dir)), "rwx------");
    // /tmp/ray is world-writable without the sticky bit, so other users could replace the dir.
    Assert.assertFalse(dir.startsWith("/tmp/ray"), dir.toString());
    Assert.assertEquals(JniUtils.getDefaultDestDir(), dir.toString());
  }
}
