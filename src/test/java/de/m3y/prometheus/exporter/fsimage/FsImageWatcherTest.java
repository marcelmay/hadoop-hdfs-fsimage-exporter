package de.m3y.prometheus.exporter.fsimage;

import org.junit.Test;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.junit.Assert.*;

public class FsImageWatcherTest {

    @Test
    public void testFindLatestFSImageFile() throws IOException {
        File tempDirectory = Files.createTempDirectory("findLatestFSImageFile").toFile();
        tempDirectory.deleteOnExit();

        // Non-existent dir
        try {
            FsImageWatcher.findLatestFSImageFile(new File(tempDirectory, "non-existent"));
            fail("Expected IllegalArgumentException");
        } catch (IllegalArgumentException ex) {
            // expected
        }

        // Empty dir
        try {
            FsImageWatcher.findLatestFSImageFile(tempDirectory);
            fail("Expected IllegalStateException");
        } catch (IllegalStateException ex) {
            // expected
        }

        final File file_1 = createTmpFile(tempDirectory, "fsimage_0000000001650677390");
        assertEquals(file_1, FsImageWatcher.findLatestFSImageFile(tempDirectory));

        final File file_2 = createTmpFile(tempDirectory, "fsimage_0000000001650677391");
        assertEquals(file_2, FsImageWatcher.findLatestFSImageFile(tempDirectory));

        final File file_3 = createTmpFile(tempDirectory, "fsimage_1000000001650677391");
        assertEquals(file_3, FsImageWatcher.findLatestFSImageFile(tempDirectory));
    }

    @Test
    public void testFindLatestFSImageFileWhileCopying() throws IOException {
        File tempDirectory = Files.createTempDirectory("findLatestFSImageFile").toFile();
        tempDirectory.deleteOnExit();

        // Non-existent dir
        try {
            FsImageWatcher.findLatestFSImageFile(new File(tempDirectory, "non-existent"));
            fail("Expected IllegalArgumentException");
        } catch (IllegalArgumentException ex) {
            // expected
        }

        // Empty dir
        try {
            FsImageWatcher.findLatestFSImageFile(tempDirectory);
            fail("Expected IllegalStateException");
        } catch (IllegalStateException ex) {
            // expected
        }

        final File file_1 = createTmpFile(tempDirectory, "fsimage_0000000001650677390");
        assertEquals(file_1, FsImageWatcher.findLatestFSImageFile(tempDirectory));

        final File file_2 = createTmpFile(tempDirectory, "fsimage_0000000001650677391");
        assertEquals(file_2, FsImageWatcher.findLatestFSImageFile(tempDirectory));

        final File file_3 = createTmpFile(tempDirectory, "fsimage_1000000001650677392._COPYING_");
        assertEquals(file_2, FsImageWatcher.findLatestFSImageFile(tempDirectory));
        assertNotEquals(file_3, FsImageWatcher.findLatestFSImageFile(tempDirectory));
    }

    @Test
    public void testConstructorValidation() throws IOException {
        File tempDirectory = Files.createTempDirectory("watcherValidation").toFile();
        tempDirectory.deleteOnExit();
        File regularFile = createTmpFile(tempDirectory, "not_a_dir");

        assertThatExceptionOfType(IllegalArgumentException.class)
                .isThrownBy(() -> new FsImageWatcher(new File(tempDirectory, "non-existent"), f -> {}))
                .withMessageContaining("does not exist");

        assertThatExceptionOfType(IllegalArgumentException.class)
                .isThrownBy(() -> new FsImageWatcher(regularFile, f -> {}))
                .withMessageContaining("is not a directory");
    }

    @Test
    public void testRunDetectsChangesAndSkipsUnchanged() throws IOException {
        File tempDirectory = Files.createTempDirectory("watcherRun").toFile();
        tempDirectory.deleteOnExit();

        List<File> detected = new ArrayList<>();
        FsImageWatcher watcher = new FsImageWatcher(tempDirectory, detected::add);

        // Empty directory: no error thrown, no notification
        watcher.run();
        assertThat(detected).isEmpty();

        // First snapshot detected
        File file1 = createTmpFile(tempDirectory, "fsimage_0001");
        watcher.run();
        assertThat(detected).containsExactly(file1);

        // Unchanged snapshot skipped
        watcher.run();
        assertThat(detected).containsExactly(file1);

        // Newer snapshot detected
        File file2 = createTmpFile(tempDirectory, "fsimage_0002");
        watcher.run();
        assertThat(detected).containsExactly(file1, file2);
    }

    private File createTmpFile(File tempDirectory, String fileName) throws IOException {
        final File newFile = new File(tempDirectory, fileName);
        assertTrue(newFile.createNewFile());
        newFile.deleteOnExit();
        return newFile;
    }
}
