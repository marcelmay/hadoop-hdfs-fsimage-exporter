package de.m3y.prometheus.exporter.fsimage;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import io.prometheus.client.Collector;
import org.junit.Test;

import static de.m3y.prometheus.assertj.MetricFamilySamplesAssert.assertThat;
import static de.m3y.prometheus.assertj.MetricFamilySamplesUtils.getMetricFamilySamples;
import static org.assertj.core.api.Assertions.assertThat;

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
    public void testParseTxId() {
        assertThat(FsImageUpdateHandler.parseTxId(new File("fsimage_0001"))).hasValue(1L);
        assertThat(FsImageUpdateHandler.parseTxId(new File("/tmp/fsimage_0000000001650677390"))).hasValue(1650677390L);
        assertThat(FsImageUpdateHandler.parseTxId(new File("fsimage_0001._COPYING_"))).isEmpty();
        assertThat(FsImageUpdateHandler.parseTxId(new File("not_an_fsimage"))).isEmpty();
    }
}
