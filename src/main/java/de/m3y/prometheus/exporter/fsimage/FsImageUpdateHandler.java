package de.m3y.prometheus.exporter.fsimage;

import de.m3y.hadoop.hdfs.hfsa.core.FsImageData;
import de.m3y.hadoop.hdfs.hfsa.core.FsImageLoader;
import io.prometheus.client.Collector;
import io.prometheus.client.Counter;
import io.prometheus.client.Gauge;
import io.prometheus.client.Summary;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.util.List;
import java.util.OptionalLong;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Loads FSImage and computes metrics.
 * <p>
 * {@link FsImageWatcher} checks for FSImage file updates and triggers {@link FsImageUpdateHandler#onFsImageChange(File)}.
 */
class FsImageUpdateHandler {
    private static final Logger LOGGER = LoggerFactory.getLogger(FsImageUpdateHandler.class);
    private static final String METRIC_POSTFIX_DIRS = "dirs";
    private static final String METRIC_POSTFIX_BLOCKS = "blocks";
    private static final String METRIC_POSTFIX_LINKS = "links";
    static final String FSIZE = "fsize";
    static final String CSIZE = "csize";
    static final String REPLICATION = "replication";
    static final String LABEL_USER_NAME = "user_name";

    private static final String HELP_NUMBER_OF_SYM_LINKS = "Number of sym links.";
    private static final String HELP_NUMBER_OF_DIRECTORIES = "Number of directories.";
    private static final String HELP_NUMBER_OF_BLOCKS = "Number of blocks.";

    static class FsMetrics {
        private static final String[] EMPTY_LABEL_NAMES = new String[]{};
        private final Gauge sumDirs;
        private final Gauge sumLinks;
        private final Gauge sumBlocks;

        FsMetrics(String prefix, String[] labelNames) {
            sumDirs = Gauge.build()
                    .name(prefix + METRIC_POSTFIX_DIRS)
                    .labelNames(labelNames)
                    .help(HELP_NUMBER_OF_DIRECTORIES).create();
            sumLinks = Gauge.build()
                    .name(prefix + METRIC_POSTFIX_LINKS)
                    .labelNames(labelNames)
                    .help(HELP_NUMBER_OF_SYM_LINKS).create();
            sumBlocks = Gauge.build()
                    .name(prefix + METRIC_POSTFIX_BLOCKS)
                    .labelNames(labelNames)
                    .help(HELP_NUMBER_OF_BLOCKS).create();
        }

        FsMetrics(String prefix) {
            this(prefix, EMPTY_LABEL_NAMES);
        }

        void update(FsImageReporter.AbstractFileSystemStats fsStats, String... labelValues) {
            if (null == labelValues || labelValues.length == 0) {
                sumDirs.set(fsStats.sumDirectories.doubleValue());
                sumLinks.set(fsStats.sumSymLinks.doubleValue());
                sumBlocks.set(fsStats.sumBlocks.doubleValue());
            } else {
                sumDirs.labels(labelValues).set(fsStats.sumDirectories.doubleValue());
                sumLinks.labels(labelValues).set(fsStats.sumSymLinks.doubleValue());
                sumBlocks.labels(labelValues).set(fsStats.sumBlocks.doubleValue());
            }
        }

        void collect(List<Collector.MetricFamilySamples> mfs) {
            mfs.addAll(sumDirs.collect());
            mfs.addAll(sumBlocks.collect());
            mfs.addAll(sumLinks.collect());
        }
    }

    private final FsMetrics overall = new FsMetrics(FsImageCollector.METRIC_PREFIX);

    // By user
    static final String METRIC_PREFIX_USER = FsImageCollector.METRIC_PREFIX + "user_";
    private final FsMetrics userFsMetrics = new FsMetrics(FsImageCollector.METRIC_PREFIX + "user_",
            new String[]{LABEL_USER_NAME});

    // By group
    static final String METRIC_PREFIX_GROUP = FsImageCollector.METRIC_PREFIX + "group_";
    static final String LABEL_GROUP_NAME = "group_name";
    private final FsMetrics groupFsMetrics = new FsMetrics(METRIC_PREFIX_GROUP,
            new String[]{LABEL_GROUP_NAME});

    // By path
    static final String METRIC_PREFIX_PATH = FsImageCollector.METRIC_PREFIX + "path_";
    static final String LABEL_PATH = "path";
    private final FsMetrics pathFsMetrics = new FsMetrics(METRIC_PREFIX_PATH,
            new String[]{LABEL_PATH});

    // By path set
    static final String METRIC_PREFIX_PATH_SET = FsImageCollector.METRIC_PREFIX + "path_set_";
    static final String LABEL_PATH_SET = "path_set";
    private final FsMetrics pathSetFsMetrics = new FsMetrics(METRIC_PREFIX_PATH_SET,
            new String[]{LABEL_PATH_SET});

    private final Summary metricLoadDuration = Summary.build()
            .name(FsImageCollector.METRIC_PREFIX + "load_duration_seconds")
            .help("Time for loading/parsing FSImage").create();
    private final Summary metricVisitDuration = Summary.build()
            .name(FsImageCollector.METRIC_PREFIX + "compute_stats_duration_seconds")
            .help("Time for computing stats for a loaded FSImage").create();
    private final Gauge metricLoadSize = Gauge.build()
            .name(FsImageCollector.METRIC_PREFIX + "load_file_size_bytes")
            .help("Size of raw FSImage").create();
    private final Counter metricLoadErrors = Counter.build()
            .name(FsImageCollector.METRIC_PREFIX + "load_errors_total")
            .help("Counts failed FSImage load/update attempts.").create();
    private final Gauge metricLastLoadTimestamp = Gauge.build()
            .name(FsImageCollector.METRIC_PREFIX + "last_load_timestamp_seconds")
            .help("Unix timestamp in seconds of the last successful FSImage load and stats computation.").create();
    private final Gauge metricLoadFileMtime = Gauge.build()
            .name(FsImageCollector.METRIC_PREFIX + "load_file_mtime_seconds")
            .help("Last modification time of the loaded FSImage file in Unix epoch seconds.").create();
    private final Gauge metricLoadTxId = Gauge.build()
            .name(FsImageCollector.METRIC_PREFIX + "load_txid")
            .help("Transaction ID (txid) of the loaded FSImage snapshot.").create();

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
     * Collects MFS.
     *
     * @param mfs the sampled metrics
     * @return true if error occurred
     */
    public boolean collectFsImageSamples(List<Collector.MetricFamilySamples> mfs) {
        FsImageReporter.Report currentReport = getFsImageReport();
        boolean hasError;
        if (null != currentReport) {
            updateMetricsFromReport(mfs, currentReport);
            hasError = currentReport.error;
        } else {
            hasError = true;
        }

        mfs.addAll(metricLoadDuration.collect());
        mfs.addAll(metricVisitDuration.collect());
        mfs.addAll(metricLoadSize.collect());
        mfs.addAll(metricLoadErrors.collect());
        mfs.addAll(metricLastLoadTimestamp.collect());
        mfs.addAll(metricLoadFileMtime.collect());
        mfs.addAll(metricLoadTxId.collect());

        return hasError;
    }

    private void updateMetricsFromReport(List<Collector.MetricFamilySamples> mfs,
                                         FsImageReporter.Report currentReport) {
        // Overall stats
        overall.update(currentReport.overallStats);
        overall.collect(mfs);

        // User stats
        for (FsImageReporter.UserStats userStat : currentReport.userStats.values()) {
            userFsMetrics.update(userStat, userStat.userName);
        }
        userFsMetrics.collect(mfs);

        // Group stats
        for (FsImageReporter.GroupStats groupStat : currentReport.groupStats.values()) {
            groupFsMetrics.update(groupStat, groupStat.groupName);
        }
        groupFsMetrics.collect(mfs);

        // Path stats
        if (currentReport.hasPathStats()) {
            for (FsImageReporter.PathStats pathStat : currentReport.pathStats.values()) {
                pathFsMetrics.update(pathStat, pathStat.path);
            }
            pathFsMetrics.collect(mfs);
        }

        // Path set stats
        if (currentReport.hasPathSetStats()) {
            for (FsImageReporter.PathStats pathStat : currentReport.pathSetStats.values()) {
                pathSetFsMetrics.update(pathStat, pathStat.path);
            }
            pathSetFsMetrics.collect(mfs);
        }

        currentReport.collect(mfs);
    }


    boolean onFsImageChange(File fsImageFile) {
        lock.lock();
        try {
            // Load new fsimage ...
            FsImageData fsImageData = loadFsImage(fsImageFile);

            // ... compute stats
            FsImageReporter.Report newReport;
            try (Summary.Timer timer = metricVisitDuration.startTimer()) {
                newReport = FsImageReporter.computeStatsReport(fsImageData, config);
            }
            report.set(newReport);
            lastLoadFailed = false;
            metricLoadSize.set(fsImageFile.length());
            long lastModifiedMillis = fsImageFile.lastModified();
            if (lastModifiedMillis > 0L) {
                metricLoadFileMtime.set(lastModifiedMillis / 1000.0);
            }
            parseTxId(fsImageFile).ifPresent(metricLoadTxId::set);
            metricLastLoadTimestamp.setToCurrentTime();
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

    private FsImageData loadFsImage(File fsImageFile) throws IOException {
        try (RandomAccessFile raFile = new RandomAccessFile(fsImageFile, "r")) {
            long startNanos = System.nanoTime();
            try (Summary.Timer timer = metricLoadDuration.startTimer()) {
                final FsImageData fsImageData = new FsImageLoader.Builder()
                        .parallel().build()
                        .load(raFile);
                if (LOGGER.isInfoEnabled()) {
                    LOGGER.info("Loaded {} with {}MiB in {}ms", fsImageFile.getAbsoluteFile(),
                            String.format("%.1f", fsImageFile.length() / 1024.0 / 1024.0),
                            TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos));
                }
                return fsImageData;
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
     * @see #onFsImageChange(File)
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

    static OptionalLong parseTxId(File fsImageFile) {
        String name = fsImageFile.getName();
        if (FsImageWatcher.FSImageFilenameFilter.FS_IMAGE_PATTERN.matcher(name).matches()) {
            try {
                return OptionalLong.of(Long.parseLong(name.substring("fsimage_".length())));
            } catch (NumberFormatException e) {
                LOGGER.warn("Can not parse txid from FSImage filename {}", name, e);
            }
        }
        return OptionalLong.empty();
    }
}
