package de.m3y.prometheus.exporter.fsimage;

import io.prometheus.metrics.model.snapshots.MetricSnapshots;
import io.prometheus.metrics.model.snapshots.Unit;
import org.junit.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.HashSet;

import static de.m3y.prometheus.assertj.PrometheusAssertions.assertThat;
import static de.m3y.prometheus.assertj.PrometheusAssertions.labels;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

public class FsImageCollectorTest {
    @Test
    public void testCollect() {
        Config config = new Config();
        config.setFsImagePath("src/test/resources");
        try (FsImageCollector fsImageCollector = new FsImageCollector(config)) {
            final MetricSnapshots snapshots = fsImageCollector.collect();

            assertThat(snapshots)
                    .metric("fsimage_scrape_requests", m -> m.hasTypeOfCounter()
                            .hasValue(1.0))
                    .metric("fsimage_compute_stats_duration_seconds", m -> m.hasTypeOfSummary()
                            .hasUnit(Unit.SECONDS)
                            .hasCount(1)
                            .hasSum(da -> da.isGreaterThan(0).isLessThan(1)))
                    .metric("fsimage_scrape_duration_seconds", m -> m.hasTypeOfGauge()
                            .hasUnit(Unit.SECONDS)
                            .hasValue(da -> da.isGreaterThan(0).isLessThan(1)))
                    .metric("fsimage_load_file_size_bytes", m -> m.hasTypeOfGauge()
                            .hasUnit(Unit.BYTES)
                            .hasValue(2420))
                    .metric("fsimage_load_errors", m -> m.hasTypeOfCounter()
                            .hasValue(0.0))
                    .metric("fsimage_last_load_timestamp_seconds", m -> m.hasTypeOfGauge()
                            .hasUnit(Unit.SECONDS)
                            .hasValue(da -> da.isGreaterThan(0)))
                    .metric("fsimage_load_file_mtime_seconds", m -> m.hasTypeOfGauge()
                            .hasUnit(Unit.SECONDS)
                            .hasValue(da -> da.isGreaterThan(0)))
                    .metric("fsimage_load_txid", m -> m.hasTypeOfGauge()
                            .hasValue(1.0))
                    .metric("fsimage_scrape_errors", m -> m.hasTypeOfCounter()
                            .hasValue(0.0))
                    .metric("fsimage_load_duration_seconds", m -> m.hasTypeOfSummary()
                            .hasUnit(Unit.SECONDS)
                            .hasSum(da -> da.isGreaterThan(0).isLessThan(1))
                            .hasCount(1));
        }
    }

    @Test
    public void testCollectNonExistingPath() {
        Config config = new Config();
        config.setFsImagePath("src/test/resources");
        config.setPaths(new HashSet<>(Collections.singletonList("/non/existing/path/.*")));
        try (FsImageCollector fsImageCollector = new FsImageCollector(config)) {
            final MetricSnapshots snapshots = fsImageCollector.collect();

            // Check no path metrics exist
            assertThat(snapshots)
                    .doesNotContainMetric("fsimage_path_dirs")
                    .doesNotContainMetric("fsimage_path_links")
                    .doesNotContainMetric("fsimage_path_fsize");
        }
    }

    @Test
    public void testCollectForPath() {
        Config config = new Config();
        config.setFsImagePath("src/test/resources");
        config.setPaths(new HashSet<>(Collections.singletonList("/datalake/.*")));
        try (FsImageCollector fsImageCollector = new FsImageCollector(config)) {
            final MetricSnapshots snapshots = fsImageCollector.collect();

            assertThat(snapshots)
                    .metric("fsimage_path_dirs", m -> m.hasTypeOfGauge()
                            .hasLabelNames("path")
                            .hasValue(labels("path", "/datalake/asset1"), 0.0)
                            .hasValue(labels("path", "/datalake/asset2"), 0.0)
                            .hasValue(labels("path", "/datalake/asset3"), 2.0))
                    .metric("fsimage_path_links", m -> m.hasTypeOfGauge()
                            .hasValue(labels("path", "/datalake/asset1"), 0.0)
                            .hasValue(labels("path", "/datalake/asset2"), 0.0)
                            .hasValue(labels("path", "/datalake/asset3"), 0.0))
                    .metric("fsimage_path_fsize", m -> m.hasTypeOfHistogram()
                            // 1st asset
                            .forLabels(labels("path", "/datalake/asset1"), dp -> dp
                                    .hasClassicHistogramData()
                                    .hasCount(0)
                                    .hasBucketCount(0.0, 0)
                                    .hasBucketCount(1048576, 0)
                                    .hasBucketCount(3.3554432E7, 0)
                                    .hasBucketCount(6.7108864E7, 0)
                                    .hasBucketCount(1.34217728E8, 0)
                                    .hasBucketCount(1.073741824E9, 0)
                                    .hasBucketCount(1.073741824E10, 0)
                                    .hasBucketCount(Double.POSITIVE_INFINITY, 0))
                            // 2nd asset
                            .forLabels(labels("path", "/datalake/asset2"), dp -> dp
                                    .hasClassicHistogramData()
                                    .hasCount(2)
                                    .hasBucketCount(0.0, 0)
                                    .hasBucketCount(1048576, 1)
                                    .hasBucketCount(3.3554432E7, 2)
                                    .hasBucketCount(6.7108864E7, 2)
                                    .hasBucketCount(1.34217728E8, 2)
                                    .hasBucketCount(1.073741824E9, 2)
                                    .hasBucketCount(1.073741824E10, 2)
                                    .hasBucketCount(Double.POSITIVE_INFINITY, 2))
                            // 3rd asset
                            .forLabels(labels("path", "/datalake/asset3"), dp -> dp
                                    .hasClassicHistogramData()
                                    .hasCount(3)
                                    .hasBucketCount(0.0, 0)
                                    .hasBucketCount(1048576, 0)
                                    .hasBucketCount(3.3554432E7, 3)
                                    .hasBucketCount(6.7108864E7, 3)
                                    .hasBucketCount(1.34217728E8, 3)
                                    .hasBucketCount(1.073741824E9, 3)
                                    .hasBucketCount(1.073741824E10, 3)
                                    .hasBucketCount(Double.POSITIVE_INFINITY, 3)));
        }
    }

    @Test
    public void testConstructorValidation() {
        Config nullPathConfig = new Config();
        assertThatExceptionOfType(IllegalArgumentException.class)
                .isThrownBy(() -> new FsImageCollector(nullPathConfig))
                .withMessageContaining("fsImagePath");

        Config emptyPathConfig = new Config();
        emptyPathConfig.setFsImagePath("");
        assertThatExceptionOfType(IllegalArgumentException.class)
                .isThrownBy(() -> new FsImageCollector(emptyPathConfig))
                .withMessageContaining("fsImagePath");

        Config nonExistentConfig = new Config();
        nonExistentConfig.setFsImagePath("src/test/resources/does-not-exist");
        assertThatExceptionOfType(IllegalArgumentException.class)
                .isThrownBy(() -> new FsImageCollector(nonExistentConfig))
                .withMessageContaining("does not exist");

        Config regularFileConfig = new Config();
        regularFileConfig.setFsImagePath("src/test/resources/fsimage_0001");
        assertThatExceptionOfType(IllegalArgumentException.class)
                .isThrownBy(() -> new FsImageCollector(regularFileConfig))
                .withMessageContaining("is not a directory");
    }

    @Test(timeout = 5000L)
    public void testCollectWhenInitialLoadFails() throws IOException {
        Path tempDir = Files.createTempDirectory("collectorInitialFail");
        tempDir.toFile().deleteOnExit();
        Path corruptFsImage = tempDir.resolve("fsimage_0001");
        corruptFsImage.toFile().deleteOnExit();
        Files.writeString(corruptFsImage, "corrupt-fsimage-content");

        Config config = new Config();
        config.setFsImagePath(tempDir.toAbsolutePath().toString());
        try (FsImageCollector fsImageCollector = new FsImageCollector(config)) {
            final MetricSnapshots snapshots = fsImageCollector.collect();

            assertThat(snapshots)
                    .metric("fsimage_scrape_requests", m -> m.hasTypeOfCounter()
                            .hasValue(1.0))
                    .metric("fsimage_scrape_errors", m -> m.hasTypeOfCounter()
                            .hasValue(1.0))
                    .metric("fsimage_load_errors", m -> m.hasTypeOfCounter()
                            .hasValue(1.0));
        }
    }
}
