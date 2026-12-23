package io.ray.runtime.util;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.PosixFileAttributes;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.UserPrincipal;
import java.util.Objects;
import org.apache.commons.io.FileUtils;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.SystemUtils;

public class BinaryFileUtil {

  public static final String CORE_WORKER_JAVA_LIBRARY = "core_worker_library_java";

  /**
   * Extract a platform-native resource file to <code>destDir</code>. Note that this a process-safe
   * operation. If multi processes extract the file to same directory concurrently, the extraction
   * will be protected by a file lock.
   *
   * <p>A file that's already in <code>destDir</code> is reused only if it's what this process would
   * have extracted, see {@link #canReuse}. Otherwise it's replaced. If other users can write to
   * <code>destDir</code>, they can still replace the file after this check, so use a private
   * directory where possible.
   *
   * @param destDir a directory to extract resource file to
   * @param fileName resource file name
   * @return extracted resource file
   */
  public static File getNativeFile(String destDir, String fileName) {
    final File dir = new File(destDir);
    if (!dir.exists()) {
      try {
        FileUtils.forceMkdir(dir);
      } catch (IOException e) {
        throw new RuntimeException("Couldn't make directory: " + dir.getAbsolutePath(), e);
      }
    }
    String resourceDir;
    if (SystemUtils.IS_OS_MAC) {
      resourceDir = "native/darwin/";
    } else if (SystemUtils.IS_OS_LINUX) {
      resourceDir = "native/linux/";
    } else {
      throw new UnsupportedOperationException("Unsupported os " + SystemUtils.OS_NAME);
    }
    try {
      return extractResource("/" + resourceDir + fileName, dir.toPath().resolve(fileName)).toFile();
    } catch (IOException e) {
      throw new RuntimeException(e);
    }
  }

  @VisibleForTesting
  static Path extractResource(String resourcePath, Path destFile) throws IOException {
    // Adding a temporary file here is used to fix the issue that when
    // a java worker crashes during extracting dynamic library file, next
    // java worker will use an incomplete file. The issue link is:
    //
    // https://github.com/ray-project/ray/issues/19341
    //
    // It's a new file with a random name and mode 0600, so other users can't open it for writing.
    final Path tempFile =
        Files.createTempFile(destFile.getParent(), destFile.getFileName().toString(), ".tmp");
    try {
      final UserPrincipal currentUser = Files.getOwner(tempFile);
      while (true) {
        // Checking a large file is slow, so don't hold the lock meanwhile. Otherwise, workers that
        // start together would wait for each other.
        final Object checkedFileKey = getFileKey(destFile);
        if (checkedFileKey != null && canReuse(destFile, resourcePath, currentUser)) {
          return destFile;
        }
        try (FileChannel lockFile =
                FileChannel.open(
                    destFile.resolveSibling("file_lock"),
                    StandardOpenOption.CREATE,
                    StandardOpenOption.WRITE);
            FileLock ignored = lockFile.lock()) {
          // If another process extracted the file in the meantime, check that one instead.
          if (Objects.equals(getFileKey(destFile), checkedFileKey)) {
            try (InputStream is = openResource(resourcePath);
                OutputStream os = Files.newOutputStream(tempFile)) {
              IOUtils.copy(is, os);
            }
            return Files.move(tempFile, destFile, StandardCopyOption.ATOMIC_MOVE);
          }
        }
      }
    } finally {
      Files.deleteIfExists(tempFile);
    }
  }

  /** Get an object that identifies the file at <code>path</code>, or null if there's none. */
  private static Object getFileKey(Path path) throws IOException {
    try {
      return Files.readAttributes(path, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS)
          .fileKey();
    } catch (NoSuchFileException e) {
      return null;
    }
  }

  /**
   * Whether <code>file</code> is a regular file with the resource's content that belongs to <code>
   * currentUser</code> and that no other user can write to.
   */
  private static boolean canReuse(Path file, String resourcePath, UserPrincipal currentUser)
      throws IOException {
    PosixFileAttributes attributes =
        Files.readAttributes(file, PosixFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
    if (!attributes.isRegularFile()
        || !attributes.owner().equals(currentUser)
        || attributes.permissions().contains(PosixFilePermission.GROUP_WRITE)
        || attributes.permissions().contains(PosixFilePermission.OTHERS_WRITE)) {
      return false;
    }
    try (InputStream expected = openResource(resourcePath);
        InputStream actual = Files.newInputStream(file)) {
      return IOUtils.contentEquals(expected, actual);
    }
  }

  private static InputStream openResource(String resourcePath) {
    return Preconditions.checkNotNull(
        BinaryFileUtil.class.getResourceAsStream(resourcePath), "%s doesn't exist.", resourcePath);
  }
}
