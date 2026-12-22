package de.m3y.prometheus.exporter.fsimage;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import io.prometheus.metrics.model.snapshots.GaugeSnapshot;
import io.prometheus.metrics.model.snapshots.MetricSnapshot;
import io.prometheus.metrics.model.snapshots.MetricSnapshots;
import io.prometheus.metrics.model.snapshots.Unit;
import org.junit.Test;

import static de.m3y.prometheus.assertj.MetricSnapshotUtils.getMetricSnapshot;
import static de.m3y.prometheus.assertj.PrometheusAssertions.assertThat;
import static de.m3y.prometheus.assertj.PrometheusAssertions.labels;
import static org.assertj.core.api.Assertions.assertThat;

public class FsImageReportUpdaterTest {

    @Test(timeout = 1000L)
    public void testGetReportWhenFileChanges() throws ExecutionException, InterruptedException, IOException {
        Config config = new Config();
        FsImageUpdateHandler fsImageReportUpdater = new FsImageUpdateHandler(config);

        try (ExecutorService executorService = Executors.newSingleThreadExecutor()) {
            final Future<FsImageReporter.Report> submit = executorService.submit(fsImageReportUpdater::getFsImageReport);
            assertThat(submit.isDone()).isFalse();

            // Trigger report generation
            final Path fsImageFile = Path.of("src/test/resources/fsimage_0001");
            double expectedMtimeSeconds = Unit.millisToSeconds(Files.getLastModifiedTime(fsImageFile).toMillis());
            double beforeLoadSeconds = Unit.millisToSeconds(System.currentTimeMillis());
            fsImageReportUpdater.onFsImageChange(fsImageFile);
            double afterLoadSeconds = Unit.millisToSeconds(System.currentTimeMillis());

            // Verify result
            final FsImageReporter.Report report = submit.get();
            assertThat(report.error).isFalse();

            List<MetricSnapshot> snapshots = new ArrayList<>();
            fsImageReportUpdater.collectFsImageSnapshots(snapshots);
            MetricSnapshots metricSnapshots = new MetricSnapshots(snapshots);

            assertThat(metricSnapshots)
                    .hasSize(24)
                    .metric("fsimage_load_errors", m -> m.hasTypeOfCounter()
                            .hasValue(0.0))
                    .metric("fsimage_last_load_timestamp_seconds", m -> m.hasTypeOfGauge()
                            .hasValue(da -> da.isBetween(beforeLoadSeconds, afterLoadSeconds)))
                    .metric("fsimage_load_file_mtime_seconds", m -> m.hasTypeOfGauge()
                            .hasValue(expectedMtimeSeconds))
                    .metric("fsimage_load_txid", m -> m.hasTypeOfGauge()
                            .hasValue(1.0))
                    .metric("fsimage_load_file_size_bytes", m -> m.hasTypeOfGauge()
                            .hasValue(2420.0));
        }
    }

    @Test
    public void testLoadFailureIncrementsErrorsAndPreservesPreviousMetadata() throws IOException {
        Config config = new Config();
        FsImageUpdateHandler fsImageReportUpdater = new FsImageUpdateHandler(config);

        final Path validFsImage = Path.of("src/test/resources/fsimage_0001");
        double expectedMtimeSeconds = Unit.millisToSeconds(Files.getLastModifiedTime(validFsImage).toMillis());
        assertThat(fsImageReportUpdater.onFsImageChange(validFsImage)).isTrue();

        List<MetricSnapshot> initialSnapshots = new ArrayList<>();
        fsImageReportUpdater.collectFsImageSnapshots(initialSnapshots);
        double initialLastLoadTimestamp = ((GaugeSnapshot) getMetricSnapshot(initialSnapshots, "fsimage_last_load_timestamp_seconds"))
                .getDataPoints().getFirst().getValue();

        // Trigger a failing load with an invalid FSImage file
        Path tempDir = Files.createTempDirectory("fsimage_corrupt");
        tempDir.toFile().deleteOnExit();
        Path corruptFsImage = tempDir.resolve("fsimage_9999");
        corruptFsImage.toFile().deleteOnExit();
        Files.writeString(corruptFsImage, "not-a-valid-fsimage");

        assertThat(fsImageReportUpdater.onFsImageChange(corruptFsImage)).isFalse();

        List<MetricSnapshot> afterFailureSnapshots = new ArrayList<>();
        boolean hasReportError = fsImageReportUpdater.collectFsImageSnapshots(afterFailureSnapshots);
        assertThat(hasReportError).isFalse();

        assertThat(new MetricSnapshots(afterFailureSnapshots))
                .metric("fsimage_load_errors", m -> m.hasTypeOfCounter()
                        .hasValue(1.0))
                .metric("fsimage_last_load_timestamp_seconds", m -> m.hasTypeOfGauge()
                        .hasValue(initialLastLoadTimestamp))
                .metric("fsimage_load_file_mtime_seconds", m -> m.hasTypeOfGauge()
                        .hasValue(expectedMtimeSeconds))
                .metric("fsimage_load_txid", m -> m.hasTypeOfGauge()
                        .hasValue(1.0))
                .metric("fsimage_load_file_size_bytes", m -> m.hasTypeOfGauge()
                        .hasValue(2420.0));
    }

    @Test(timeout = 2000L)
    public void testInitialLoadFailureWakesWaitersAndRecoversOnRetry() throws Exception {
        Config config = new Config();
        FsImageUpdateHandler handler = new FsImageUpdateHandler(config, 5, TimeUnit.SECONDS);

        Path tempDir = Files.createTempDirectory("fsimage_initial_fail");
        tempDir.toFile().deleteOnExit();
        Path corruptFsImage = tempDir.resolve("fsimage_0001");
        corruptFsImage.toFile().deleteOnExit();
        Files.writeString(corruptFsImage, "not-a-valid-fsimage");

        try (ExecutorService executor = Executors.newSingleThreadExecutor()) {
            Future<FsImageReporter.Report> waitingScrape = executor.submit(handler::getFsImageReport);
            assertThat(waitingScrape.isDone()).isFalse();

            assertThat(handler.onFsImageChange(corruptFsImage)).isFalse();

            // Waiter must wake up promptly with null instead of hanging
            assertThat(waitingScrape.get(1, TimeUnit.SECONDS)).isNull();
        }

        // Subsequent scrape returns immediately with error=true and still exposes operational metrics
        List<MetricSnapshot> failedSnapshots = new ArrayList<>();
        assertThat(handler.collectFsImageSnapshots(failedSnapshots)).isTrue();
        assertThat(new MetricSnapshots(failedSnapshots))
                .metric("fsimage_load_errors", m -> m.hasTypeOfCounter()
                        .hasValue(1.0));

        // Recovery on subsequent valid load
        Path validFsImage = Path.of("src/test/resources/fsimage_0001");
        assertThat(handler.onFsImageChange(validFsImage)).isTrue();

        List<MetricSnapshot> recoveredSnapshots = new ArrayList<>();
        assertThat(handler.collectFsImageSnapshots(recoveredSnapshots)).isFalse();
        assertThat(new MetricSnapshots(recoveredSnapshots))
                .hasSize(24)
                .metric("fsimage_load_errors", m -> m.hasTypeOfCounter()
                        .hasValue(1.0));
    }

    @Test(timeout = 2000L)
    public void testGetReportReturnsImmediatelyWhenWaitTimeoutIsZero() {
        Config config = new Config();
        config.setInitialLoadWaitTimeoutSeconds(0);
        FsImageUpdateHandler handler = new FsImageUpdateHandler(config);

        assertThat(handler.getFsImageReport()).isNull();
        List<MetricSnapshot> snapshots = new ArrayList<>();
        assertThat(handler.collectFsImageSnapshots(snapshots)).isTrue();
        assertThat(new MetricSnapshots(snapshots))
                .metric("fsimage_load_errors", m -> m.hasTypeOfCounter()
                        .hasValue(0.0))
                .metric("fsimage_load_file_size_bytes", m -> m.hasTypeOfGauge()
                        .hasValue(0.0))
                .metric("fsimage_last_load_timestamp_seconds", m -> m.hasTypeOfGauge()
                        .hasValue(0.0))
                .metric("fsimage_load_file_mtime_seconds", m -> m.hasTypeOfGauge()
                        .hasValue(0.0))
                .metric("fsimage_load_txid", m -> m.hasTypeOfGauge()
                        .hasValue(0.0));
    }

    @Test(timeout = 2000L)
    public void testGetReportTimesOutWhenNoSnapshotArrives() {
        Config config = new Config();
        FsImageUpdateHandler handler = new FsImageUpdateHandler(config, 50, TimeUnit.MILLISECONDS);

        List<MetricSnapshot> snapshots = new ArrayList<>();
        assertThat(handler.collectFsImageSnapshots(snapshots)).isTrue();
        assertThat(new MetricSnapshots(snapshots))
                .metric("fsimage_load_errors", m -> m.hasTypeOfCounter()
                        .hasValue(0.0));
    }

    @Test(timeout = 2000L)
    public void testGetReportIsInterruptible() throws InterruptedException {
        Config config = new Config();
        FsImageUpdateHandler handler = new FsImageUpdateHandler(config, 5, TimeUnit.SECONDS);

        CountDownLatch started = new CountDownLatch(1);
        AtomicReference<FsImageReporter.Report> result = new AtomicReference<>();
        AtomicBoolean wasInterrupted = new AtomicBoolean(false);

        Thread t = new Thread(() -> {
            started.countDown();
            result.set(handler.getFsImageReport());
            wasInterrupted.set(Thread.currentThread().isInterrupted());
        });
        t.start();
        assertThat(started.await(1, TimeUnit.SECONDS)).isTrue();
        t.interrupt();
        t.join(1000L);

        assertThat(t.isAlive()).isFalse();
        assertThat(result.get()).isNull();
        assertThat(wasInterrupted.get()).isTrue();
    }

    @Test(timeout = 2000L)
    public void testShutdownWakesWaitingThreads() throws Exception {
        Config config = new Config();
        FsImageUpdateHandler handler = new FsImageUpdateHandler(config, 5, TimeUnit.SECONDS);

        try (ExecutorService executor = Executors.newSingleThreadExecutor()) {
            Future<FsImageReporter.Report> waiting = executor.submit(handler::getFsImageReport);
            assertThat(waiting.isDone()).isFalse();

            handler.shutdown();
            assertThat(waiting.get(1, TimeUnit.SECONDS)).isNull();
        }
    }

    @Test
    public void testReloadDropsRemovedPathAndPathSetMetrics() {
        Config config = new Config();
        config.setPaths(Set.of("/datalake/asset1", "/datalake/asset2"));
        config.setPathSets(Map.of(
                "setA", List.of("/datalake/asset1"),
                "setB", List.of("/datalake/asset2")
        ));
        FsImageUpdateHandler handler = new FsImageUpdateHandler(config);
        Path fsImage = Path.of("src/test/resources/fsimage_0001");

        // Initial load has both paths and both path sets
        assertThat(handler.onFsImageChange(fsImage)).isTrue();
        List<MetricSnapshot> initialSnapshots = new ArrayList<>();
        assertThat(handler.collectFsImageSnapshots(initialSnapshots)).isFalse();

        assertThat(sampleLabelValues(initialSnapshots, "fsimage_path_dirs"))
                .containsExactlyInAnyOrder("/datalake/asset1", "/datalake/asset2");
        assertThat(sampleLabelValues(initialSnapshots, "fsimage_path_blocks"))
                .containsExactlyInAnyOrder("/datalake/asset1", "/datalake/asset2");
        assertThat(sampleLabelValues(initialSnapshots, "fsimage_path_links"))
                .containsExactlyInAnyOrder("/datalake/asset1", "/datalake/asset2");
        assertThat(sampleLabelValues(initialSnapshots, "fsimage_path_set_dirs"))
                .containsExactlyInAnyOrder("setA", "setB");
        assertThat(sampleLabelValues(initialSnapshots, "fsimage_path_set_blocks"))
                .containsExactlyInAnyOrder("setA", "setB");
        assertThat(sampleLabelValues(initialSnapshots, "fsimage_path_set_links"))
                .containsExactlyInAnyOrder("setA", "setB");

        // Reload where /datalake/asset2 and setB are no longer present
        config.setPaths(Set.of("/datalake/asset1"));
        config.setPathSets(Map.of("setA", List.of("/datalake/asset1")));
        assertThat(handler.onFsImageChange(fsImage)).isTrue();

        List<MetricSnapshot> reloadedSnapshots = new ArrayList<>();
        assertThat(handler.collectFsImageSnapshots(reloadedSnapshots)).isFalse();

        assertThat(sampleLabelValues(reloadedSnapshots, "fsimage_path_dirs"))
                .containsExactly("/datalake/asset1");
        assertThat(sampleLabelValues(reloadedSnapshots, "fsimage_path_blocks"))
                .containsExactly("/datalake/asset1");
        assertThat(sampleLabelValues(reloadedSnapshots, "fsimage_path_links"))
                .containsExactly("/datalake/asset1");
        assertThat(new MetricSnapshots(reloadedSnapshots))
                .metric("fsimage_path_dirs", m -> m.hasTypeOfGauge()
                        .hasValue(labels("path", "/datalake/asset1"), 0.0));
        assertThat(sampleLabelValues(reloadedSnapshots, "fsimage_path_set_dirs"))
                .containsExactly("setA");
        assertThat(sampleLabelValues(reloadedSnapshots, "fsimage_path_set_blocks"))
                .containsExactly("setA");
        assertThat(sampleLabelValues(reloadedSnapshots, "fsimage_path_set_links"))
                .containsExactly("setA");

        // Reload where no configured paths or path sets match
        config.setPaths(Set.of("/non/existing"));
        config.setPathSets(Map.of());
        assertThat(handler.onFsImageChange(fsImage)).isTrue();

        List<MetricSnapshot> emptyPathSnapshots = new ArrayList<>();
        assertThat(handler.collectFsImageSnapshots(emptyPathSnapshots)).isFalse();
        assertThat(new MetricSnapshots(emptyPathSnapshots))
                .doesNotContainMetric("fsimage_path_dirs")
                .doesNotContainMetric("fsimage_path_set_dirs");
    }

    @Test(timeout = 10000L)
    public void testConcurrentScrapesDuringReloadSeeConsistentMetrics() throws Exception {
        Config config = new Config();
        config.setPaths(Set.of("/datalake/asset1"));
        FsImageUpdateHandler handler = new FsImageUpdateHandler(config);
        Path fsImage1 = Path.of("src/test/resources/fsimage_0001");
        double mtime1Seconds = Unit.millisToSeconds(Files.getLastModifiedTime(fsImage1).toMillis());

        Path tempDir = Files.createTempDirectory("fsimage_concurrent_reload");
        tempDir.toFile().deleteOnExit();
        Path fsImage2 = tempDir.resolve("fsimage_0002");
        fsImage2.toFile().deleteOnExit();
        Files.copy(fsImage1, fsImage2);
        Instant distinctMtime = Instant.ofEpochSecond(1_700_000_000L);
        Files.setLastModifiedTime(fsImage2, FileTime.from(distinctMtime));
        double mtime2Seconds = Unit.millisToSeconds(Files.getLastModifiedTime(fsImage2).toMillis());

        assertThat(handler.onFsImageChange(fsImage1)).isTrue();

        AtomicBoolean running = new AtomicBoolean(true);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        int scraperThreads = 4;

        try (ExecutorService pool = Executors.newFixedThreadPool(scraperThreads)) {
            List<Future<?>> futures = new ArrayList<>();
            for (int i = 0; i < scraperThreads; i++) {
                futures.add(pool.submit(() -> {
                    while (running.get() && failure.get() == null) {
                        try {
                            List<MetricSnapshot> snapshots = new ArrayList<>();
                            handler.collectFsImageSnapshots(snapshots);
                            Set<String> dirPaths = sampleLabelValues(snapshots, "fsimage_path_dirs");
                            Set<String> blockPaths = sampleLabelValues(snapshots, "fsimage_path_blocks");
                            Set<String> linkPaths = sampleLabelValues(snapshots, "fsimage_path_links");
                            Set<String> fsizePaths = sampleLabelValues(snapshots, "fsimage_path_fsize");
                            assertThat(dirPaths).isEqualTo(fsizePaths);
                            assertThat(blockPaths).isEqualTo(fsizePaths);
                            assertThat(linkPaths).isEqualTo(fsizePaths);

                            double txId = gaugeValue(snapshots, "fsimage_load_txid");
                            double mtimeSeconds = gaugeValue(snapshots, "fsimage_load_file_mtime_seconds");
                            if (txId == 1.0) {
                                assertThat(dirPaths).containsExactly("/datalake/asset1");
                                assertThat(mtimeSeconds).isEqualTo(mtime1Seconds);
                            } else if (txId == 2.0) {
                                assertThat(dirPaths).containsExactlyInAnyOrder("/datalake/asset2", "/datalake/asset3");
                                assertThat(mtimeSeconds).isEqualTo(mtime2Seconds);
                            } else {
                                throw new AssertionError("Unexpected txId: " + txId);
                            }
                        } catch (Throwable t) {
                            failure.compareAndSet(null, t);
                        }
                    }
                }));
            }

            for (int i = 0; i < 10; i++) {
                if (i % 2 == 0) {
                    config.setPaths(Set.of("/datalake/asset2", "/datalake/asset3"));
                    assertThat(handler.onFsImageChange(fsImage2)).isTrue();
                } else {
                    config.setPaths(Set.of("/datalake/asset1"));
                    assertThat(handler.onFsImageChange(fsImage1)).isTrue();
                }
            }

            running.set(false);
            for (Future<?> f : futures) {
                f.get(2, TimeUnit.SECONDS);
            }
        }

        assertThat(failure.get()).isNull();
    }

    private static double gaugeValue(List<MetricSnapshot> snapshots, String metricName) {
        return ((GaugeSnapshot) getMetricSnapshot(snapshots, metricName))
                .getDataPoints().getFirst().getValue();
    }

    private static Set<String> sampleLabelValues(List<MetricSnapshot> snapshots, String metricName) {
        return getMetricSnapshot(snapshots, metricName).getDataPoints().stream()
                .map(dp -> dp.getLabels().getValue(0))
                .collect(Collectors.toSet());
    }

    @Test
    public void testParseTxId() {
        assertThat(FsImageUpdateHandler.parseTxId(Path.of("fsimage_0001"))).hasValue(1L);
        assertThat(FsImageUpdateHandler.parseTxId(Path.of("/tmp/fsimage_0000000001650677390"))).hasValue(1650677390L);
        assertThat(FsImageUpdateHandler.parseTxId(Path.of("fsimage_0001._COPYING_"))).isEmpty();
        assertThat(FsImageUpdateHandler.parseTxId(Path.of("not_an_fsimage"))).isEmpty();
        assertThat(FsImageUpdateHandler.parseTxId(Path.of("/"))).isEmpty();
    }
}
