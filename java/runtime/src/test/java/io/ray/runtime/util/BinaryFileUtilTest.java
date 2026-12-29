package io.ray.runtime.util;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import org.apache.commons.io.FileUtils;
import org.apache.commons.io.IOUtils;
import org.testng.Assert;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class BinaryFileUtilTest {

  // Any resource works, so use one that doesn't need the native library to be built.
  private static final String RESOURCE = "/io/ray/runtime/util/BinaryFileUtil.class";

  private Path dir;
  private Path destFile;
  private byte[] content;

  @BeforeMethod
  public void setUp() throws IOException {
    dir = Files.createTempDirectory("binary_file_util_test");
    destFile = dir.resolve("lib.so");
    try (InputStream is = BinaryFileUtil.class.getResourceAsStream(RESOURCE)) {
      content = IOUtils.toByteArray(is);
    }
  }

  @AfterMethod(alwaysRun = true)
  public void tearDown() {
    FileUtils.deleteQuietly(dir.toFile());
  }

  private Object inode() throws IOException {
    return Files.getAttribute(destFile, "unix:ino");
  }

  private void extractAndCheck() throws IOException {
    Assert.assertEquals(BinaryFileUtil.extractResource(RESOURCE, destFile), destFile);
    Assert.assertFalse(Files.isSymbolicLink(destFile));
    Assert.assertEquals(Files.readAllBytes(destFile), content);
    Assert.assertEquals(
        PosixFilePermissions.toString(Files.getPosixFilePermissions(destFile)), "rw-------");
    // No temp files are left behind.
    Assert.assertEqualsNoOrder(dir.toFile().list(), new String[] {"lib.so", "file_lock"});
  }

  @Test
  public void testReuseExtractedFile() throws IOException {
    extractAndCheck();
    Object inode = inode();
    extractAndCheck();
    Assert.assertEquals(inode(), inode);
  }

  @Test
  public void testReplaceFileWithOtherContent() throws IOException {
    Files.write(destFile, "planted".getBytes());
    Files.setPosixFilePermissions(destFile, PosixFilePermissions.fromString("rw-------"));
    extractAndCheck();
  }

  @Test
  public void testReplaceFileWritableByOthers() throws IOException {
    for (String mode : new String[] {"rw--w----", "rw-----w-"}) {
      extractAndCheck();
      Files.setPosixFilePermissions(destFile, PosixFilePermissions.fromString(mode));
      extractAndCheck();
    }
  }

  @Test
  public void testReplaceSymlink() throws IOException {
    Path target = Files.createTempFile("binary_file_util_test", null);
    try {
      Files.write(target, content);
      Files.createSymbolicLink(destFile, target);
      extractAndCheck();
      Assert.assertTrue(Files.exists(target));
    } finally {
      Files.delete(target);
    }
  }
}
