package de.m3y.prometheus.exporter.fsimage;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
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

import io.prometheus.client.Collector;
import org.junit.Test;

import static de.m3y.prometheus.assertj.MetricFamilySamplesAssert.assertThat;
import static de.m3y.prometheus.assertj.MetricFamilySamplesAssert.labelValues;
import static de.m3y.prometheus.assertj.MetricFamilySamplesUtils.getMetricFamilySamples;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

public class FsImageReportUpdaterTest {

    @Test(timeout = 1000L)
    public void testGetReportWhenFileChanges() throws ExecutionException, InterruptedException {
        Config config = new Config();
        FsImageUpdateHandler fsImageReportUpdater = new FsImageUpdateHandler(config);

        try (ExecutorService executorService = Executors.newSingleThreadExecutor()) {
            final Future<FsImageReporter.Report> submit = executorService.submit(fsImageReportUpdater::getFsImageReport);
            assertThat(submit.isDone()).isFalse();

            // Trigger report generation
            final File fsImageFile = new File("src/test/resources/fsimage_0001");
            double beforeLoadSeconds = System.currentTimeMillis() / 1000.0;
            fsImageReportUpdater.onFsImageChange(fsImageFile);
            double afterLoadSeconds = System.currentTimeMillis() / 1000.0;

            // Verify result
            final FsImageReporter.Report report = submit.get();
            assertThat(report.error).isFalse();

            List<Collector.MetricFamilySamples> mfs = new ArrayList<>();
            fsImageReportUpdater.collectFsImageSamples(mfs);
            assertThat(mfs).hasSize(24);

            assertThat(getMetricFamilySamples(mfs, "fsimage_load_errors"))
                    .hasTypeOfCounter()
                    .hasSampleValue(0.0);
            assertThat(getMetricFamilySamples(mfs, "fsimage_last_load_timestamp_seconds"))
                    .hasTypeOfGauge()
                    .hasSampleValue(da -> da.isBetween(beforeLoadSeconds, afterLoadSeconds));
            assertThat(getMetricFamilySamples(mfs, "fsimage_load_file_mtime_seconds"))
                    .hasTypeOfGauge()
                    .hasSampleValue(fsImageFile.lastModified() / 1000.0);
            assertThat(getMetricFamilySamples(mfs, "fsimage_load_txid"))
                    .hasTypeOfGauge()
                    .hasSampleValue(1.0);
            assertThat(getMetricFamilySamples(mfs, "fsimage_load_file_size_bytes"))
                    .hasTypeOfGauge()
                    .hasSampleValue(2420.0);
        }
    }

    @Test
    public void testLoadFailureIncrementsErrorsAndPreservesPreviousMetadata() throws IOException {
        Config config = new Config();
        FsImageUpdateHandler fsImageReportUpdater = new FsImageUpdateHandler(config);

        final File validFsImage = new File("src/test/resources/fsimage_0001");
        assertThat(fsImageReportUpdater.onFsImageChange(validFsImage)).isTrue();

        List<Collector.MetricFamilySamples> initialMfs = new ArrayList<>();
        fsImageReportUpdater.collectFsImageSamples(initialMfs);
        double initialLastLoadTimestamp = getMetricFamilySamples(initialMfs, "fsimage_last_load_timestamp_seconds")
                .samples.getFirst().value;

        // Trigger a failing load with an invalid FSImage file
        File tempDir = Files.createTempDirectory("fsimage_corrupt").toFile();
        tempDir.deleteOnExit();
        File corruptFsImage = new File(tempDir, "fsimage_9999");
        corruptFsImage.deleteOnExit();
        Files.writeString(corruptFsImage.toPath(), "not-a-valid-fsimage");

        assertThat(fsImageReportUpdater.onFsImageChange(corruptFsImage)).isFalse();

        List<Collector.MetricFamilySamples> afterFailureMfs = new ArrayList<>();
        boolean hasReportError = fsImageReportUpdater.collectFsImageSamples(afterFailureMfs);
        assertThat(hasReportError).isFalse();

        assertThat(getMetricFamilySamples(afterFailureMfs, "fsimage_load_errors"))
                .hasTypeOfCounter()
                .hasSampleValue(1.0);
        assertThat(getMetricFamilySamples(afterFailureMfs, "fsimage_last_load_timestamp_seconds"))
                .hasTypeOfGauge()
                .hasSampleValue(initialLastLoadTimestamp);
        assertThat(getMetricFamilySamples(afterFailureMfs, "fsimage_load_file_mtime_seconds"))
                .hasTypeOfGauge()
                .hasSampleValue(validFsImage.lastModified() / 1000.0);
        assertThat(getMetricFamilySamples(afterFailureMfs, "fsimage_load_txid"))
                .hasTypeOfGauge()
                .hasSampleValue(1.0);
        assertThat(getMetricFamilySamples(afterFailureMfs, "fsimage_load_file_size_bytes"))
                .hasTypeOfGauge()
                .hasSampleValue(2420.0);
    }

    @Test(timeout = 2000L)
    public void testInitialLoadFailureWakesWaitersAndRecoversOnRetry() throws Exception {
        Config config = new Config();
        FsImageUpdateHandler handler = new FsImageUpdateHandler(config, 5, TimeUnit.SECONDS);

        File tempDir = Files.createTempDirectory("fsimage_initial_fail").toFile();
        tempDir.deleteOnExit();
        File corruptFsImage = new File(tempDir, "fsimage_0001");
        corruptFsImage.deleteOnExit();
        Files.writeString(corruptFsImage.toPath(), "not-a-valid-fsimage");

        try (ExecutorService executor = Executors.newSingleThreadExecutor()) {
            Future<FsImageReporter.Report> waitingScrape = executor.submit(handler::getFsImageReport);
            assertThat(waitingScrape.isDone()).isFalse();

            assertThat(handler.onFsImageChange(corruptFsImage)).isFalse();

            // Waiter must wake up promptly with null instead of hanging
            assertThat(waitingScrape.get(1, TimeUnit.SECONDS)).isNull();
        }

        // Subsequent scrape returns immediately with error=true and still exposes operational metrics
        List<Collector.MetricFamilySamples> failedMfs = new ArrayList<>();
        assertThat(handler.collectFsImageSamples(failedMfs)).isTrue();
        assertThat(getMetricFamilySamples(failedMfs, "fsimage_load_errors"))
                .hasTypeOfCounter()
                .hasSampleValue(1.0);

        // Recovery on subsequent valid load
        File validFsImage = new File("src/test/resources/fsimage_0001");
        assertThat(handler.onFsImageChange(validFsImage)).isTrue();

        List<Collector.MetricFamilySamples> recoveredMfs = new ArrayList<>();
        assertThat(handler.collectFsImageSamples(recoveredMfs)).isFalse();
        assertThat(recoveredMfs).hasSize(24);
        assertThat(getMetricFamilySamples(recoveredMfs, "fsimage_load_errors"))
                .hasTypeOfCounter()
                .hasSampleValue(1.0);
    }

    @Test(timeout = 2000L)
    public void testGetReportReturnsImmediatelyWhenWaitTimeoutIsZero() {
        Config config = new Config();
        config.setInitialLoadWaitTimeoutSeconds(0);
        FsImageUpdateHandler handler = new FsImageUpdateHandler(config);

        assertThat(handler.getFsImageReport()).isNull();
        List<Collector.MetricFamilySamples> mfs = new ArrayList<>();
        assertThat(handler.collectFsImageSamples(mfs)).isTrue();
        assertThat(getMetricFamilySamples(mfs, "fsimage_load_errors"))
                .hasTypeOfCounter()
                .hasSampleValue(0.0);
    }

    @Test(timeout = 2000L)
    public void testGetReportTimesOutWhenNoSnapshotArrives() {
        Config config = new Config();
        FsImageUpdateHandler handler = new FsImageUpdateHandler(config, 50, TimeUnit.MILLISECONDS);

        List<Collector.MetricFamilySamples> mfs = new ArrayList<>();
        assertThat(handler.collectFsImageSamples(mfs)).isTrue();
        assertThat(getMetricFamilySamples(mfs, "fsimage_load_errors"))
                .hasTypeOfCounter()
                .hasSampleValue(0.0);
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
        File fsImage = new File("src/test/resources/fsimage_0001");

        // Initial load has both paths and both path sets
        assertThat(handler.onFsImageChange(fsImage)).isTrue();
        List<Collector.MetricFamilySamples> initialMfs = new ArrayList<>();
        assertThat(handler.collectFsImageSamples(initialMfs)).isFalse();

        assertThat(sampleLabelValues(initialMfs, "fsimage_path_dirs"))
                .containsExactlyInAnyOrder("/datalake/asset1", "/datalake/asset2");
        assertThat(sampleLabelValues(initialMfs, "fsimage_path_blocks"))
                .containsExactlyInAnyOrder("/datalake/asset1", "/datalake/asset2");
        assertThat(sampleLabelValues(initialMfs, "fsimage_path_links"))
                .containsExactlyInAnyOrder("/datalake/asset1", "/datalake/asset2");
        assertThat(sampleLabelValues(initialMfs, "fsimage_path_set_dirs"))
                .containsExactlyInAnyOrder("setA", "setB");
        assertThat(sampleLabelValues(initialMfs, "fsimage_path_set_blocks"))
                .containsExactlyInAnyOrder("setA", "setB");
        assertThat(sampleLabelValues(initialMfs, "fsimage_path_set_links"))
                .containsExactlyInAnyOrder("setA", "setB");

        // Reload where /datalake/asset2 and setB are no longer present
        config.setPaths(Set.of("/datalake/asset1"));
        config.setPathSets(Map.of("setA", List.of("/datalake/asset1")));
        assertThat(handler.onFsImageChange(fsImage)).isTrue();

        List<Collector.MetricFamilySamples> reloadedMfs = new ArrayList<>();
        assertThat(handler.collectFsImageSamples(reloadedMfs)).isFalse();

        assertThat(sampleLabelValues(reloadedMfs, "fsimage_path_dirs"))
                .containsExactly("/datalake/asset1");
        assertThat(sampleLabelValues(reloadedMfs, "fsimage_path_blocks"))
                .containsExactly("/datalake/asset1");
        assertThat(sampleLabelValues(reloadedMfs, "fsimage_path_links"))
                .containsExactly("/datalake/asset1");
        assertThat(getMetricFamilySamples(reloadedMfs, "fsimage_path_dirs"))
                .hasTypeOfGauge()
                .hasSampleValue(labelValues("/datalake/asset1"), 0.0);
        assertThat(sampleLabelValues(reloadedMfs, "fsimage_path_set_dirs"))
                .containsExactly("setA");
        assertThat(sampleLabelValues(reloadedMfs, "fsimage_path_set_blocks"))
                .containsExactly("setA");
        assertThat(sampleLabelValues(reloadedMfs, "fsimage_path_set_links"))
                .containsExactly("setA");

        // Reload where no configured paths or path sets match
        config.setPaths(Set.of("/non/existing"));
        config.setPathSets(Map.of());
        assertThat(handler.onFsImageChange(fsImage)).isTrue();

        List<Collector.MetricFamilySamples> emptyPathMfs = new ArrayList<>();
        assertThat(handler.collectFsImageSamples(emptyPathMfs)).isFalse();
        assertThatExceptionOfType(IllegalArgumentException.class)
                .isThrownBy(() -> getMetricFamilySamples(emptyPathMfs, "fsimage_path_dirs"));
        assertThatExceptionOfType(IllegalArgumentException.class)
                .isThrownBy(() -> getMetricFamilySamples(emptyPathMfs, "fsimage_path_set_dirs"));
    }

    @Test(timeout = 10000L)
    public void testConcurrentScrapesDuringReloadSeeConsistentMetrics() throws Exception {
        Config config = new Config();
        config.setPaths(Set.of("/datalake/asset1"));
        FsImageUpdateHandler handler = new FsImageUpdateHandler(config);
        File fsImage = new File("src/test/resources/fsimage_0001");
        assertThat(handler.onFsImageChange(fsImage)).isTrue();

        AtomicBoolean running = new AtomicBoolean(true);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        int scraperThreads = 4;

        try (ExecutorService pool = Executors.newFixedThreadPool(scraperThreads)) {
            List<Future<?>> futures = new ArrayList<>();
            for (int i = 0; i < scraperThreads; i++) {
                futures.add(pool.submit(() -> {
                    while (running.get() && failure.get() == null) {
                        try {
                            List<Collector.MetricFamilySamples> mfs = new ArrayList<>();
                            handler.collectFsImageSamples(mfs);
                            Set<String> dirPaths = sampleLabelValues(mfs, "fsimage_path_dirs");
                            Set<String> blockPaths = sampleLabelValues(mfs, "fsimage_path_blocks");
                            Set<String> linkPaths = sampleLabelValues(mfs, "fsimage_path_links");
                            Set<String> fsizePaths = sampleLabelValues(mfs, "fsimage_path_fsize");
                            assertThat(dirPaths).isEqualTo(fsizePaths);
                            assertThat(blockPaths).isEqualTo(fsizePaths);
                            assertThat(linkPaths).isEqualTo(fsizePaths);
                        } catch (Throwable t) {
                            failure.compareAndSet(null, t);
                        }
                    }
                }));
            }

            for (int i = 0; i < 10; i++) {
                config.setPaths(i % 2 == 0
                        ? Set.of("/datalake/asset2", "/datalake/asset3")
                        : Set.of("/datalake/asset1"));
                assertThat(handler.onFsImageChange(fsImage)).isTrue();
            }

            running.set(false);
            for (Future<?> f : futures) {
                f.get(2, TimeUnit.SECONDS);
            }
        }

        assertThat(failure.get()).isNull();
    }

    private static Set<String> sampleLabelValues(List<Collector.MetricFamilySamples> mfs, String metricName) {
        return getMetricFamilySamples(mfs, metricName).samples.stream()
                .map(s -> s.labelValues.getFirst())
                .collect(Collectors.toSet());
    }

    @Test
    public void testParseTxId() {
        assertThat(FsImageUpdateHandler.parseTxId(new File("fsimage_0001"))).hasValue(1L);
        assertThat(FsImageUpdateHandler.parseTxId(new File("/tmp/fsimage_0000000001650677390"))).hasValue(1650677390L);
        assertThat(FsImageUpdateHandler.parseTxId(new File("fsimage_0001._COPYING_"))).isEmpty();
        assertThat(FsImageUpdateHandler.parseTxId(new File("not_an_fsimage"))).isEmpty();
    }
}
