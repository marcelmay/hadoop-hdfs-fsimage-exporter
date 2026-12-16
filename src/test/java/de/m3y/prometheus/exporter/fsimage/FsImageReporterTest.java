package de.m3y.prometheus.exporter.fsimage;

import de.m3y.hadoop.hdfs.hfsa.core.FsImageData;
import de.m3y.hadoop.hdfs.hfsa.core.FsImageLoader;
import io.prometheus.client.Collector;
import io.prometheus.client.Histogram;
import io.prometheus.client.Summary;
import org.junit.Test;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;

public class FsImageReporterTest {

    @Test
    public void testExpandPaths() throws IOException {
        final FsImageData fsImageData;
        try (RandomAccessFile file = new RandomAccessFile("src/test/resources/fsimage_0001", "r")) {
            fsImageData = new FsImageLoader.Builder()
                    .build()
                    .load(file);
        }
        Set<String> paths = FsImageReporter.expandPaths(fsImageData,
                new HashSet<>(Arrays.asList("/tmp" /* Non existent */, "/user/m.*", "/datalake/a.*")));
        assertThat(paths).contains("/datalake/asset3", "/datalake/asset1", "/datalake/asset2", "/user/mm");

        paths = FsImageReporter.expandPaths(fsImageData,
                new HashSet<>(Collections.singletonList("/datalake/.*")));
        assertThat(paths)
                .hasSize(3)
                .contains("/datalake/asset3", "/datalake/asset1", "/datalake/asset2");

        paths = FsImageReporter.expandPaths(fsImageData,
                new HashSet<>(Collections.singletonList("/datalake/.*[2,3]")));
        assertThat(paths)
                .hasSize(2)
                .contains("/datalake/asset3",  "/datalake/asset2");

        paths = FsImageReporter.expandPaths(fsImageData,
                new HashSet<>(Collections.singletonList("/datal.*e/.*")));
        assertThat(paths)
                .hasSize(3)
                .contains( "/datalake/asset1", "/datalake/asset2", "/datalake/asset3");

        paths = FsImageReporter.expandPaths(fsImageData,
                new HashSet<>(Collections.singletonList("/test.*/foo")));
        assertThat(paths)
                .hasSize(1)
                .contains("/test3/foo");

        paths = FsImageReporter.expandPaths(fsImageData,
                new HashSet<>(Collections.singletonList("/test3/.*/.*")));
        assertThat(paths)
                .hasSize(1)
                .contains("/test3/foo/bar");
    }

    @Test
    public void testExpandPathsIgnoresFiles() throws IOException {
        final FsImageData fsImageData;
        try (RandomAccessFile file = new RandomAccessFile("src/test/resources/fsimage_0001", "r")) {
            fsImageData = new FsImageLoader.Builder()
                    .build()
                    .load(file);
        }

        Set<String> paths = FsImageReporter.expandPaths(fsImageData,
                Set.of("/test_2KiB.img", "/datalake/asset2/test_1KiB.img", "/datalake/asset2/test_1KiB.img/sub"));
        assertThat(paths).isEmpty();

        Config config = new Config();
        config.setPaths(Set.of("/datalake/asset2/test_1KiB.img", "/datalake/asset2"));
        FsImageReporter.Report report = FsImageReporter.computeStatsReport(fsImageData, config);
        assertThat(report.pathStats).containsOnlyKeys("/datalake/asset2");
        assertThat(report.pathStats.get("/datalake/asset2").sumDirectories.longValue()).isZero();
    }

    @Test
    public void testHistogramMetricAdapterCount() {
        Histogram histogram = Histogram.build()
                .name("test_histogram_count")
                .help("Test histogram")
                .buckets(10, 100, 1000)
                .create();
        FsImageReporter.MetricAdapter adapter = new FsImageReporter.HistogramMetricAdapter(histogram.labels());

        assertThat(adapter.count()).isZero();

        adapter.observe(5);
        adapter.observe(50);
        adapter.observe(500);
        adapter.observe(5000);

        assertThat(adapter.count()).isEqualTo(4L);
    }

    @Test
    public void testSummaryMetricAdapterCount() {
        Summary summary = Summary.build()
                .name("test_summary_count")
                .help("Test summary")
                .create();
        FsImageReporter.MetricAdapter adapter = new FsImageReporter.SummaryMetricAdapter(summary.labels());

        assertThat(adapter.count()).isZero();

        adapter.observe(5);
        adapter.observe(50);

        assertThat(adapter.count()).isEqualTo(2L);
    }

    @Test
    public void testReportCollectReturnsPreCollectedSamples() throws IOException {
        final FsImageData fsImageData;
        try (RandomAccessFile file = new RandomAccessFile("src/test/resources/fsimage_0001", "r")) {
            fsImageData = new FsImageLoader.Builder()
                    .build()
                    .load(file);
        }

        FsImageReporter.Report report = FsImageReporter.computeStatsReport(fsImageData, new Config());

        List<Collector.MetricFamilySamples> first = new ArrayList<>();
        List<Collector.MetricFamilySamples> second = new ArrayList<>();
        report.collect(first);
        report.collect(second);

        assertThat(first).isNotEmpty().hasSameSizeAs(second);
        for (int i = 0; i < first.size(); i++) {
            assertThat(first.get(i)).isSameAs(second.get(i));
        }
    }

    @Test
    public void testUnfinalizedReportCollectThrows() {
        FsImageReporter.Report unfinalized = new FsImageReporter.Report(new Config());
        assertThatIllegalStateException().isThrownBy(() -> unfinalized.collect(new ArrayList<>()));
    }
}
