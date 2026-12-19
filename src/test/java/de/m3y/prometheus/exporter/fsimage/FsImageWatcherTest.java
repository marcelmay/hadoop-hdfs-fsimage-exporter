package de.m3y.prometheus.exporter.fsimage;

import org.junit.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.junit.Assert.*;

public class FsImageWatcherTest {

    @Test
    public void testFindLatestFSImageFile() throws IOException {
        Path tempDirectory = Files.createTempDirectory("findLatestFSImageFile");
        tempDirectory.toFile().deleteOnExit();

        // Non-existent dir
        assertThatExceptionOfType(IllegalArgumentException.class)
                .isThrownBy(() -> FsImageWatcher.findLatestFSImageFile(tempDirectory.resolve("non-existent")))
                .withMessageContaining("does not exist");

        // Empty dir
        assertThatExceptionOfType(IllegalStateException.class)
                .isThrownBy(() -> FsImageWatcher.findLatestFSImageFile(tempDirectory))
                .withMessageContaining("No fsimage file(s) found");

        final Path file1 = createTmpFile(tempDirectory, "fsimage_0000000001650677390");
        assertEquals(file1, FsImageWatcher.findLatestFSImageFile(tempDirectory));

        // Regular file passed instead of directory
        assertThatExceptionOfType(IllegalArgumentException.class)
                .isThrownBy(() -> FsImageWatcher.findLatestFSImageFile(file1))
                .withMessageContaining("is not a directory");

        final Path file2 = createTmpFile(tempDirectory, "fsimage_0000000001650677391");
        assertEquals(file2, FsImageWatcher.findLatestFSImageFile(tempDirectory));

        final Path file3 = createTmpFile(tempDirectory, "fsimage_1000000001650677391");
        assertEquals(file3, FsImageWatcher.findLatestFSImageFile(tempDirectory));

        // Directory matching pattern must be ignored
        Path matchingSubDir = Files.createDirectory(tempDirectory.resolve("fsimage_9999999999999999999"));
        matchingSubDir.toFile().deleteOnExit();
        assertEquals(file3, FsImageWatcher.findLatestFSImageFile(tempDirectory));
    }

    @Test
    public void testFindLatestFSImageFileWhileCopying() throws IOException {
        Path tempDirectory = Files.createTempDirectory("findLatestFSImageFile");
        tempDirectory.toFile().deleteOnExit();

        // Non-existent dir
        assertThatExceptionOfType(IllegalArgumentException.class)
                .isThrownBy(() -> FsImageWatcher.findLatestFSImageFile(tempDirectory.resolve("non-existent")));

        // Empty dir
        assertThatExceptionOfType(IllegalStateException.class)
                .isThrownBy(() -> FsImageWatcher.findLatestFSImageFile(tempDirectory));

        final Path file1 = createTmpFile(tempDirectory, "fsimage_0000000001650677390");
        assertEquals(file1, FsImageWatcher.findLatestFSImageFile(tempDirectory));

        final Path file2 = createTmpFile(tempDirectory, "fsimage_0000000001650677391");
        assertEquals(file2, FsImageWatcher.findLatestFSImageFile(tempDirectory));

        final Path file3 = createTmpFile(tempDirectory, "fsimage_1000000001650677392._COPYING_");
        assertEquals(file2, FsImageWatcher.findLatestFSImageFile(tempDirectory));
        assertNotEquals(file3, FsImageWatcher.findLatestFSImageFile(tempDirectory));
    }

    @Test
    public void testConstructorValidation() throws IOException {
        Path tempDirectory = Files.createTempDirectory("watcherValidation");
        tempDirectory.toFile().deleteOnExit();
        Path regularFile = createTmpFile(tempDirectory, "not_a_dir");

        assertThatExceptionOfType(IllegalArgumentException.class)
                .isThrownBy(() -> new FsImageWatcher(null, f -> true))
                .withMessageContaining("must not be null");

        assertThatExceptionOfType(IllegalArgumentException.class)
                .isThrownBy(() -> new FsImageWatcher(tempDirectory, null))
                .withMessageContaining("must not be null");

        assertThatExceptionOfType(IllegalArgumentException.class)
                .isThrownBy(() -> new FsImageWatcher(tempDirectory.resolve("non-existent"), f -> true))
                .withMessageContaining("does not exist");

        assertThatExceptionOfType(IllegalArgumentException.class)
                .isThrownBy(() -> new FsImageWatcher(regularFile, f -> true))
                .withMessageContaining("is not a directory");
    }

    @Test
    public void testRunDetectsChangesAndSkipsUnchanged() throws IOException {
        Path tempDirectory = Files.createTempDirectory("watcherRun");
        tempDirectory.toFile().deleteOnExit();

        List<Path> detected = new ArrayList<>();
        FsImageWatcher watcher = new FsImageWatcher(tempDirectory, detected::add);

        // Empty directory: no error thrown, no notification
        watcher.run();
        assertThat(detected).isEmpty();

        // First snapshot detected
        Path file1 = createTmpFile(tempDirectory, "fsimage_0001");
        watcher.run();
        assertThat(detected).containsExactly(file1);

        // Unchanged snapshot skipped
        watcher.run();
        assertThat(detected).containsExactly(file1);

        // Newer snapshot detected
        Path file2 = createTmpFile(tempDirectory, "fsimage_0002");
        watcher.run();
        assertThat(detected).containsExactly(file1, file2);
    }

    @Test
    public void testRunRetriesWhenChangeHandlerReturnsFalse() throws IOException {
        Path tempDirectory = Files.createTempDirectory("watcherRetryFalse");
        tempDirectory.toFile().deleteOnExit();
        Path file1 = createTmpFile(tempDirectory, "fsimage_0001");

        List<Path> attempts = new ArrayList<>();
        FsImageWatcher watcher = new FsImageWatcher(tempDirectory, file -> {
            attempts.add(file);
            return attempts.size() >= 2;
        });

        // First attempt fails -> should not mark file1 as latest
        watcher.run();
        assertThat(attempts).containsExactly(file1);

        // Second attempt retries file1 and succeeds
        watcher.run();
        assertThat(attempts).containsExactly(file1, file1);

        // Third run skips already processed file1
        watcher.run();
        assertThat(attempts).containsExactly(file1, file1);
    }

    @Test
    public void testRunCatchesUnexpectedExceptionAndRetries() throws IOException {
        Path tempDirectory = Files.createTempDirectory("watcherRetryException");
        tempDirectory.toFile().deleteOnExit();
        Path file1 = createTmpFile(tempDirectory, "fsimage_0001");

        List<Path> attempts = new ArrayList<>();
        FsImageWatcher watcher = new FsImageWatcher(tempDirectory, file -> {
            attempts.add(file);
            if (attempts.size() == 1) {
                throw new RuntimeException("transient failure");
            }
            return true;
        });

        // First attempt throws unexpected RuntimeException -> must be caught, not propagated
        watcher.run();
        assertThat(attempts).containsExactly(file1);

        // Second attempt retries file1 and succeeds
        watcher.run();
        assertThat(attempts).containsExactly(file1, file1);

        // Third run skips already processed file1
        watcher.run();
        assertThat(attempts).containsExactly(file1, file1);
    }

    private Path createTmpFile(Path tempDirectory, String fileName) throws IOException {
        final Path newFile = Files.createFile(tempDirectory.resolve(fileName));
        newFile.toFile().deleteOnExit();
        return newFile;
    }
}
