package de.m3y.prometheus.exporter.fsimage;

import de.m3y.hadoop.hdfs.hfsa.core.FsImageData;
import de.m3y.hadoop.hdfs.hfsa.core.FsImageLoader;
import io.prometheus.metrics.core.datapoints.Timer;
import io.prometheus.metrics.core.metrics.Counter;
import io.prometheus.metrics.core.metrics.Gauge;
import io.prometheus.metrics.core.metrics.Summary;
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
    private final Gauge metricLoadSize = Gauge.builder()
            .name(FsImageCollector.METRIC_PREFIX + "load_file_size_bytes")
            .unit(Unit.BYTES)
            .help("Size of raw FSImage")
            .build();
    private final Counter metricLoadErrors = Counter.builder()
            .name(FsImageCollector.METRIC_PREFIX + "load_errors_total")
            .withoutExemplars()
            .help("Counts failed FSImage load/update attempts.")
            .build();
    private final Gauge metricLastLoadTimestamp = Gauge.builder()
            .name(FsImageCollector.METRIC_PREFIX + "last_load_timestamp_seconds")
            .unit(Unit.SECONDS)
            .help("Unix timestamp in seconds of the last successful FSImage load and stats computation.")
            .build();
    private final Gauge metricLoadFileMtime = Gauge.builder()
            .name(FsImageCollector.METRIC_PREFIX + "load_file_mtime_seconds")
            .unit(Unit.SECONDS)
            .help("Last modification time of the loaded FSImage file in Unix epoch seconds.")
            .build();
    private final Gauge metricLoadTxId = Gauge.builder()
            .name(FsImageCollector.METRIC_PREFIX + "load_txid")
            .help("Transaction ID (txid) of the loaded FSImage snapshot.")
            .build();

    private final ReentrantLock lock = new ReentrantLock();
    private final Condition reportUpdated = lock.newCondition();
    private final AtomicReference<FsImageReporter.Report> report = new AtomicReference<>();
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
        FsImageReporter.Report currentReport = getFsImageReport();
        boolean hasError;
        if (null != currentReport) {
            currentReport.collect(snapshots);
            hasError = currentReport.error;
        } else {
            hasError = true;
        }

        snapshots.add(metricLoadDuration.collect());
        snapshots.add(metricVisitDuration.collect());
        snapshots.add(metricLoadSize.collect());
        snapshots.add(metricLoadErrors.collect());
        snapshots.add(metricLastLoadTimestamp.collect());
        snapshots.add(metricLoadFileMtime.collect());
        snapshots.add(metricLoadTxId.collect());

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
            report.set(newReport);
            lastLoadFailed = false;
            metricLoadSize.set(fileSizeBytes);
            if (lastModifiedMillis > 0L) {
                metricLoadFileMtime.set(Unit.millisToSeconds(lastModifiedMillis));
            }
            parseTxId(fsImageFile).ifPresent(metricLoadTxId::set);
            metricLastLoadTimestamp.set(Unit.millisToSeconds(System.currentTimeMillis()));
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
        FsImageReporter.Report currentReport = report.get();
        if (null != currentReport || lastLoadFailed || closed) {
            return currentReport;
        }

        long remainingNanos = initialReportWaitTimeoutNanos;
        if (remainingNanos <= 0L) {
            return report.get();
        }

        long deadlineNanos = System.nanoTime() + remainingNanos;
        boolean locked = false;
        try {
            locked = lock.tryLock(remainingNanos, TimeUnit.NANOSECONDS);
            if (!locked) {
                LOGGER.warn("Timed out waiting for initial FSImage report");
                return report.get();
            }
            while (null == report.get() && !lastLoadFailed && !closed) {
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

        return report.get();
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
