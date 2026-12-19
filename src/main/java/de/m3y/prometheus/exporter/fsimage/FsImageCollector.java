package de.m3y.prometheus.exporter.fsimage;

import io.prometheus.metrics.core.datapoints.Timer;
import io.prometheus.metrics.core.metrics.Counter;
import io.prometheus.metrics.core.metrics.Gauge;
import io.prometheus.metrics.model.registry.MultiCollector;
import io.prometheus.metrics.model.snapshots.MetricSnapshot;
import io.prometheus.metrics.model.snapshots.MetricSnapshots;
import io.prometheus.metrics.model.snapshots.Unit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Collects stats from Hadoop FSImage.
 * <p>
 * Note:
 * <ul>
 * <li>A background thread watches and parses FSImage, therefore not blocking metrics collection itself.
 * Parse time depends on FSImage size and can be up to minutes.
 * <p>
 * See {@link FsImageWatcher}
 * </li>
 * </ul>
 */
public class FsImageCollector implements MultiCollector, AutoCloseable {
    private static final Logger LOGGER = LoggerFactory.getLogger(FsImageCollector.class);

    static final String METRIC_PREFIX = "fsimage_";

    private final Counter scrapeRequests = Counter.builder()
            .name(METRIC_PREFIX + "scrape_requests_total")
            .withoutExemplars()
            .help("Exporter requests made")
            .build();
    private final Counter scrapeErrors = Counter.builder()
            .name(METRIC_PREFIX + "scrape_errors_total")
            .withoutExemplars()
            .help("Counts failed scrapes.")
            .build();
    private final Gauge scrapeDuration = Gauge.builder()
            .name(METRIC_PREFIX + "scrape_duration_seconds")
            .unit(Unit.SECONDS)
            .help("Scrape duration")
            .build();

    private final FsImageUpdateHandler fsImageReportUpdater;


    private final ScheduledExecutorService scheduler;

    FsImageCollector(Config config) {
        if (null == config) {
            throw new IllegalArgumentException("Configuration must not be null");
        }
        config.validate();

        Path fsImageDir = Path.of(config.getFsImagePath());
        if (!Files.exists(fsImageDir)) {
            throw new IllegalArgumentException("The directory for FSImage snapshots (fsImagePath) " +
                    fsImageDir.toAbsolutePath() + " does not exist");
        }
        if (!Files.isDirectory(fsImageDir)) {
            throw new IllegalArgumentException("The directory for FSImage snapshots (fsImagePath) " +
                    fsImageDir.toAbsolutePath() + " is not a directory");
        }

        fsImageReportUpdater = new FsImageUpdateHandler(config);
        FsImageWatcher fsImageWatcher = new FsImageWatcher(fsImageDir,
                fsImageReportUpdater::onFsImageChange);

        scheduler = Executors.newSingleThreadScheduledExecutor(
                Thread.ofPlatform().daemon().name("fsimage-watcher").factory());
        scheduler.scheduleWithFixedDelay(fsImageWatcher, 0 /* Trigger immediately */, 60, TimeUnit.SECONDS);
    }

    @Override
    public MetricSnapshots collect() {
        List<MetricSnapshot> snapshots = new ArrayList<>();

        Timer timer = scrapeDuration.startTimer();
        try {
            scrapeRequests.inc();

            if (fsImageReportUpdater.collectFsImageSnapshots(snapshots)) {
                scrapeErrors.inc();
            }
        } catch (Exception e) {
            scrapeErrors.inc();
            LOGGER.error("FSImage scrape failed", e);
        } finally {
            timer.observeDuration();
        }

        snapshots.add(scrapeDuration.collect());
        snapshots.add(scrapeRequests.collect());
        snapshots.add(scrapeErrors.collect());

        return new MetricSnapshots(snapshots);
    }

    /**
     * Closes resources such as scheduler for background parsing thread.
     */
    public void shutdown() {
        fsImageReportUpdater.shutdown();
        scheduler.shutdown();
        try {
            if (!scheduler.awaitTermination(5, TimeUnit.SECONDS)) {
                LOGGER.warn("FSImage watcher did not terminate in time, forcing shutdown");
                scheduler.shutdownNow();
            }
        } catch (InterruptedException e) {
            scheduler.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public void close() {
        shutdown();
    }

}

