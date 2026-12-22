package de.m3y.prometheus.exporter.fsimage;

import de.m3y.hadoop.hdfs.hfsa.core.FsImageData;
import de.m3y.hadoop.hdfs.hfsa.core.FsImageLoader;
import io.prometheus.metrics.core.datapoints.Timer;
import io.prometheus.metrics.core.metrics.Counter;
import io.prometheus.metrics.core.metrics.Summary;
import io.prometheus.metrics.model.snapshots.GaugeSnapshot;
import io.prometheus.metrics.model.snapshots.GaugeSnapshot.GaugeDataPointSnapshot;
import io.prometheus.metrics.model.snapshots.Labels;
import io.prometheus.metrics.model.snapshots.MetricMetadata;
import io.prometheus.metrics.model.snapshots.MetricSnapshot;
import io.prometheus.metrics.model.snapshots.Unit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.List;
import java.util.OptionalLong;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Loads FSImage and computes metrics.
 * <p>
 * {@link FsImageWatcher} checks for FSImage file updates and triggers {@link FsImageUpdateHandler#onFsImageChange(Path)}.
 */
class FsImageUpdateHandler {
    private static final Logger LOGGER = LoggerFactory.getLogger(FsImageUpdateHandler.class);

    private static final MetricMetadata METADATA_LOAD_SIZE = new MetricMetadata(
            FsImageCollector.METRIC_PREFIX + "load_file_size_bytes",
            "Size of raw FSImage",
            Unit.BYTES);
    private static final MetricMetadata METADATA_LAST_LOAD_TIMESTAMP = new MetricMetadata(
            FsImageCollector.METRIC_PREFIX + "last_load_timestamp_seconds",
            "Unix timestamp in seconds of the last successful FSImage load and stats computation.",
            Unit.SECONDS);
    private static final MetricMetadata METADATA_LOAD_FILE_MTIME = new MetricMetadata(
            FsImageCollector.METRIC_PREFIX + "load_file_mtime_seconds",
            "Last modification time of the loaded FSImage file in Unix epoch seconds.",
            Unit.SECONDS);
    private static final MetricMetadata METADATA_LOAD_TXID = new MetricMetadata(
            FsImageCollector.METRIC_PREFIX + "load_txid",
            "Transaction ID (txid) of the loaded FSImage snapshot.");
    private static final List<MetricSnapshot> INITIAL_METADATA_SNAPSHOTS =
            buildMetadataSnapshots(0.0, 0.0, 0.0, 0.0);

    record LoadedSnapshot(
            FsImageReporter.Report report,
            double loadFileSizeBytes,
            double lastLoadTimestampSeconds,
            double loadFileMtimeSeconds,
            double loadTxId,
            List<MetricSnapshot> metadataSnapshots) {

        static LoadedSnapshot of(FsImageReporter.Report report, double loadFileSizeBytes,
                                 double lastLoadTimestampSeconds, double loadFileMtimeSeconds, double loadTxId) {
            List<MetricSnapshot> metadata = buildMetadataSnapshots(
                    loadFileSizeBytes, lastLoadTimestampSeconds, loadFileMtimeSeconds, loadTxId);
            return new LoadedSnapshot(report, loadFileSizeBytes, lastLoadTimestampSeconds,
                    loadFileMtimeSeconds, loadTxId, metadata);
        }
    }

    private final Summary metricLoadDuration = Summary.builder()
            .name(FsImageCollector.METRIC_PREFIX + "load_duration_seconds")
            .unit(Unit.SECONDS)
            .withoutExemplars()
            .help("Time for loading/parsing FSImage")
            .build();
    private final Summary metricVisitDuration = Summary.builder()
            .name(FsImageCollector.METRIC_PREFIX + "compute_stats_duration_seconds")
            .unit(Unit.SECONDS)
            .withoutExemplars()
            .help("Time for computing stats for a loaded FSImage")
            .build();
    private final Counter metricLoadErrors = Counter.builder()
            .name(FsImageCollector.METRIC_PREFIX + "load_errors_total")
            .withoutExemplars()
            .help("Counts failed FSImage load/update attempts.")
            .build();

    private final ReentrantLock lock = new ReentrantLock();
    private final Condition reportUpdated = lock.newCondition();
    private final AtomicReference<LoadedSnapshot> loadedSnapshot = new AtomicReference<>();
    private final Config config;
    private final long initialReportWaitTimeoutNanos;
    private volatile boolean lastLoadFailed;
    private volatile boolean closed;

    public FsImageUpdateHandler(Config config) {
        this(config, config.getInitialLoadWaitTimeoutSeconds(), TimeUnit.SECONDS);
    }

    FsImageUpdateHandler(Config config, long initialReportWaitTimeout, TimeUnit unit) {
        this.config = config;
        this.initialReportWaitTimeoutNanos = unit.toNanos(initialReportWaitTimeout);
    }

    /**
     * Collects metric snapshots.
     *
     * @param snapshots the collected metric snapshots
     * @return true if error occurred
     */
    public boolean collectFsImageSnapshots(List<MetricSnapshot> snapshots) {
        LoadedSnapshot current = getLoadedSnapshot();
        boolean hasError;
        if (null != current) {
            current.report().collect(snapshots);
            hasError = current.report().error;
        } else {
            hasError = true;
        }

        snapshots.add(metricLoadDuration.collect());
        snapshots.add(metricVisitDuration.collect());
        snapshots.add(metricLoadErrors.collect());
        snapshots.addAll(null != current ? current.metadataSnapshots() : INITIAL_METADATA_SNAPSHOTS);

        return hasError;
    }

    boolean onFsImageChange(Path fsImageFile) {
        lock.lock();
        try {
            BasicFileAttributes attrs = Files.readAttributes(fsImageFile, BasicFileAttributes.class);
            long fileSizeBytes = attrs.size();
            long lastModifiedMillis = attrs.lastModifiedTime().toMillis();

            // Load new fsimage ...
            FsImageData fsImageData = loadFsImage(fsImageFile, fileSizeBytes);

            // ... compute stats
            FsImageReporter.Report newReport;
            Timer timer = metricVisitDuration.startTimer();
            try {
                newReport = FsImageReporter.computeStatsReport(fsImageData, config);
            } finally {
                timer.observeDuration();
            }

            LoadedSnapshot previous = loadedSnapshot.get();
            double fileMtimeSeconds = lastModifiedMillis > 0L
                    ? Unit.millisToSeconds(lastModifiedMillis)
                    : (null != previous ? previous.loadFileMtimeSeconds() : 0.0);
            OptionalLong parsedTxId = parseTxId(fsImageFile);
            double txId = parsedTxId.isPresent()
                    ? parsedTxId.getAsLong()
                    : (null != previous ? previous.loadTxId() : 0.0);
            double lastLoadTimestampSeconds = Unit.millisToSeconds(System.currentTimeMillis());

            // Publish report and per-snapshot metadata atomically so concurrent scrapes cannot observe torn state
            loadedSnapshot.set(LoadedSnapshot.of(
                    newReport, fileSizeBytes, lastLoadTimestampSeconds, fileMtimeSeconds, txId));
            lastLoadFailed = false;
            reportUpdated.signalAll(); // Notify any waits
            return !newReport.error;
        } catch (Exception e) {
            lastLoadFailed = true;
            metricLoadErrors.inc();
            LOGGER.error("Can not load FSImage {}", fsImageFile, e);
            reportUpdated.signalAll(); // Wake waiters so initial scrape does not hang on failure
            return false;
        } finally {
            lock.unlock();
        }
    }

    private FsImageData loadFsImage(Path fsImageFile, long fileSizeBytes) throws IOException {
        try (RandomAccessFile raFile = new RandomAccessFile(fsImageFile.toFile(), "r")) {
            long startNanos = System.nanoTime();
            Timer timer = metricLoadDuration.startTimer();
            try {
                final FsImageData fsImageData = new FsImageLoader.Builder()
                        .parallel().build()
                        .load(raFile);
                if (LOGGER.isInfoEnabled()) {
                    LOGGER.info("Loaded {} with {}MiB in {}ms", fsImageFile.toAbsolutePath(),
                            String.format("%.1f", fileSizeBytes / 1024.0 / 1024.0),
                            TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos));
                }
                return fsImageData;
            } finally {
                timer.observeDuration();
            }
        }
    }

    /**
     * Gets the current report.
     * <p>
     * Waits up to the configured timeout if the current report has never been computed before and is still pending /
     * in computation. Returns immediately if initial loading failed, the handler was closed, or the thread is
     * interrupted.
     *
     * @return the current FSImage report, or null if no report is available yet or initial loading failed
     * @see #onFsImageChange(Path)
     */
    FsImageReporter.Report getFsImageReport() {
        LoadedSnapshot current = getLoadedSnapshot();
        return null != current ? current.report() : null;
    }

    private LoadedSnapshot getLoadedSnapshot() {
        LoadedSnapshot current = loadedSnapshot.get();
        if (null != current || lastLoadFailed || closed) {
            return current;
        }

        long remainingNanos = initialReportWaitTimeoutNanos;
        if (remainingNanos <= 0L) {
            return loadedSnapshot.get();
        }

        long deadlineNanos = System.nanoTime() + remainingNanos;
        boolean locked = false;
        try {
            locked = lock.tryLock(remainingNanos, TimeUnit.NANOSECONDS);
            if (!locked) {
                LOGGER.warn("Timed out waiting for initial FSImage report");
                return loadedSnapshot.get();
            }
            while (null == loadedSnapshot.get() && !lastLoadFailed && !closed) {
                remainingNanos = deadlineNanos - System.nanoTime();
                if (remainingNanos <= 0L) {
                    LOGGER.warn("Timed out waiting for initial FSImage report");
                    break;
                }
                reportUpdated.awaitNanos(remainingNanos);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            LOGGER.warn("Interrupted while waiting for initial FSImage report");
        } finally {
            if (locked) {
                lock.unlock();
            }
        }

        return loadedSnapshot.get();
    }

    private static List<MetricSnapshot> buildMetadataSnapshots(
            double loadFileSizeBytes, double lastLoadTimestampSeconds,
            double loadFileMtimeSeconds, double loadTxId) {
        return List.of(
                gaugeSnapshot(METADATA_LOAD_SIZE, loadFileSizeBytes),
                gaugeSnapshot(METADATA_LAST_LOAD_TIMESTAMP, lastLoadTimestampSeconds),
                gaugeSnapshot(METADATA_LOAD_FILE_MTIME, loadFileMtimeSeconds),
                gaugeSnapshot(METADATA_LOAD_TXID, loadTxId)
        );
    }

    private static GaugeSnapshot gaugeSnapshot(MetricMetadata metadata, double value) {
        return new GaugeSnapshot(metadata, List.of(new GaugeDataPointSnapshot(value, Labels.EMPTY, null)));
    }

    void shutdown() {
        closed = true;
        boolean locked = false;
        try {
            locked = lock.tryLock(50, TimeUnit.MILLISECONDS);
            if (locked) {
                reportUpdated.signalAll();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            if (locked) {
                lock.unlock();
            }
        }
    }

    static OptionalLong parseTxId(Path fsImageFile) {
        Path fileName = fsImageFile.getFileName();
        if (null == fileName) {
            return OptionalLong.empty();
        }
        String name = fileName.toString();
        if (FsImageWatcher.FS_IMAGE_PATTERN.matcher(name).matches()) {
            try {
                return OptionalLong.of(Long.parseLong(name.substring("fsimage_".length())));
            } catch (NumberFormatException e) {
                LOGGER.warn("Can not parse txid from FSImage filename {}", name, e);
            }
        }
        return OptionalLong.empty();
    }
}
