package de.m3y.prometheus.exporter.fsimage;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.function.Predicate;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/**
 * Watches fsimage for changes (filename version increment) and triggers update handler function.
 */
public class FsImageWatcher implements Runnable {
    private static final Logger LOGGER = LoggerFactory.getLogger(FsImageWatcher.class);
    static final Pattern FS_IMAGE_PATTERN = Pattern.compile("fsimage_\\d+");

    /**
     * Sorts descending by file name.
     * Pattern is 'fsimage_&lt;ZERO-PREFIXED-FIXED-LENGTH-NUMBER&gt;'.
     *
     * @see #FS_IMAGE_PATTERN
     */
    static final Comparator<Path> FSIMAGE_FILENAME_COMPARATOR =
            Comparator.comparing((Path path) -> path.getFileName().toString()).reversed();

    private final Path fsImageDir;
    private Path latestFsImageFile;
    private final Predicate<Path> changeHandler;

    public FsImageWatcher(Path fsImageDir, Predicate<Path> changeHandler) {
        if (null == fsImageDir) {
            throw new IllegalArgumentException("fsImageDir must not be null");
        }
        if (null == changeHandler) {
            throw new IllegalArgumentException("changeHandler must not be null");
        }
        if (!Files.exists(fsImageDir)) {
            throw new IllegalArgumentException(fsImageDir.toAbsolutePath() + " does not exist");
        }
        if (!Files.isDirectory(fsImageDir)) {
            throw new IllegalArgumentException(fsImageDir.toAbsolutePath() + " is not a directory");
        }

        this.changeHandler = changeHandler;
        this.fsImageDir = fsImageDir;
    }

    @Override
    public void run() {
        try {
            Path fsImageFile = findLatestFSImageFile(fsImageDir);
            if (!fsImageFile.equals(latestFsImageFile)) {
                LOGGER.debug("Detected changes (old={}, new={})",
                        null == latestFsImageFile ? "" : latestFsImageFile.toAbsolutePath(),
                        fsImageFile.toAbsolutePath());
                // Notify and only record as latest on success so transient failures are retried
                if (changeHandler.test(fsImageFile)) {
                    latestFsImageFile = fsImageFile;
                }
            } else {
                LOGGER.debug("Skipping previously discovered {}", fsImageFile.toAbsolutePath());
            }
        } catch (IllegalArgumentException | IllegalStateException ex) {
            LOGGER.warn("Can not detect fsimage file : {}", ex.getMessage());
        } catch (Exception ex) {
            LOGGER.error("Unexpected error while watching fsimage directory {}", fsImageDir.toAbsolutePath(), ex);
        }
    }

    static Path findLatestFSImageFile(Path fsImageDir) throws IOException {
        if (!Files.exists(fsImageDir)) {
            throw new IllegalArgumentException("Directory " + fsImageDir.toAbsolutePath() + " for fsimage files does not exist");
        }
        if (!Files.isDirectory(fsImageDir)) {
            throw new IllegalArgumentException("Path " + fsImageDir.toAbsolutePath() + " for fsimage files is not a directory");
        }

        try (Stream<Path> files = Files.list(fsImageDir)) {
            return files
                    .filter(FsImageWatcher::isFsImageFile)
                    .min(FSIMAGE_FILENAME_COMPARATOR)
                    .orElseThrow(() -> new IllegalStateException(
                            "No fsimage file(s) found in " + fsImageDir.toAbsolutePath()
                                    + " matching pattern " + FS_IMAGE_PATTERN));
        }
    }

    private static boolean isFsImageFile(Path path) {
        Path fileName = path.getFileName();
        return null != fileName
                && Files.isRegularFile(path)
                && FS_IMAGE_PATTERN.matcher(fileName.toString()).matches();
    }
}
