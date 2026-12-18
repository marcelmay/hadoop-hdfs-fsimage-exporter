package de.m3y.prometheus.exporter.fsimage;

import de.m3y.hadoop.hdfs.hfsa.core.FsImageData;
import de.m3y.hadoop.hdfs.hfsa.core.FsImageLoader;
import de.m3y.hadoop.hdfs.hfsa.util.FsUtil;
import io.prometheus.metrics.model.snapshots.MetricSnapshot;
import io.prometheus.metrics.model.snapshots.MetricSnapshots;
import org.apache.hadoop.hdfs.protocol.SystemErasureCodingPolicies;
import org.apache.hadoop.hdfs.protocol.proto.HdfsProtos;
import org.apache.hadoop.hdfs.server.namenode.FsImageProto;
import org.junit.Test;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static de.m3y.prometheus.assertj.PrometheusAssertions.assertThat;
import static de.m3y.prometheus.assertj.PrometheusAssertions.labels;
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
    public void testSkipFileDistributionSwitchesBetweenHistogramAndSummary() throws IOException {
        final FsImageData fsImageData;
        try (RandomAccessFile file = new RandomAccessFile("src/test/resources/fsimage_0001", "r")) {
            fsImageData = new FsImageLoader.Builder()
                    .build()
                    .load(file);
        }

        Config config = new Config();
        config.setPaths(Set.of("/datalake/asset2"));
        config.setPathSets(Map.of("asset2", List.of("/datalake/asset2")));
        config.setSkipFileDistributionForGroupStats(true);
        config.setSkipFileDistributionForUserStats(false);
        config.setSkipFileDistributionForPathStats(true);
        config.setSkipFileDistributionForPathSetStats(false);

        FsImageReporter.Report report = FsImageReporter.computeStatsReport(fsImageData, config);
        List<MetricSnapshot> snapshots = new ArrayList<>();
        report.collect(snapshots);

        assertThat(new MetricSnapshots(snapshots))
                .metric("fsimage_fsize", m -> m.hasTypeOfHistogram()
                        .hasCount(16))
                .metric("fsimage_csize", m -> m.hasTypeOfHistogram()
                        .hasCount(16))
                .metric("fsimage_group_fsize", m -> m.hasTypeOfSummary()
                        .hasCount(labels("group_name", "supergroup"), 13))
                .metric("fsimage_user_fsize", m -> m.hasTypeOfHistogram()
                        .forLabels(labels("user_name", "mm"), dp -> dp
                                .hasClassicHistogramData()
                                .hasCount(14)))
                .metric("fsimage_path_fsize", m -> m.hasTypeOfSummary()
                        .hasCount(labels("path", "/datalake/asset2"), 2))
                .metric("fsimage_path_set_fsize", m -> m.hasTypeOfHistogram()
                        .forLabels(labels("path_set", "asset2"), dp -> dp
                                .hasClassicHistogramData()
                                .hasCount(2)));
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

        List<MetricSnapshot> first = new ArrayList<>();
        List<MetricSnapshot> second = new ArrayList<>();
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

    @Test
    public void testGetConsumedFileSizeMatchesFsUtil() {
        FsImageProto.INodeSection.INodeFile replicatedFile = FsImageProto.INodeSection.INodeFile.newBuilder()
                .setReplication(3)
                .addBlocks(HdfsProtos.BlockProto.newBuilder().setBlockId(1).setGenStamp(1).setNumBytes(1024).build())
                .addBlocks(HdfsProtos.BlockProto.newBuilder().setBlockId(2).setGenStamp(1).setNumBytes(2048).build())
                .build();
        long replicatedFileSize = FsUtil.getFileSize(replicatedFile);
        assertThat(replicatedFileSize).isEqualTo(3072L);
        assertThat(FsImageReporter.getConsumedFileSize(replicatedFile, replicatedFileSize))
                .isEqualTo(FsUtil.getConsumedFileSize(replicatedFile))
                .isEqualTo(9216L);

        FsImageProto.INodeSection.INodeFile emptyFile = FsImageProto.INodeSection.INodeFile.newBuilder()
                .setReplication(3)
                .build();
        long emptyFileSize = FsUtil.getFileSize(emptyFile);
        assertThat(FsImageReporter.getConsumedFileSize(emptyFile, emptyFileSize))
                .isEqualTo(FsUtil.getConsumedFileSize(emptyFile))
                .isZero();

        byte ecPolicyId = SystemErasureCodingPolicies.getPolicies().getFirst().getId();
        FsImageProto.INodeSection.INodeFile ecFile = FsImageProto.INodeSection.INodeFile.newBuilder()
                .setErasureCodingPolicyID(ecPolicyId)
                .addBlocks(HdfsProtos.BlockProto.newBuilder().setBlockId(3).setGenStamp(1).setNumBytes(2_000_000).build())
                .build();
        long ecFileSize = FsUtil.getFileSize(ecFile);
        assertThat(FsImageReporter.getConsumedFileSize(ecFile, ecFileSize))
                .isEqualTo(FsUtil.getConsumedFileSize(ecFile))
                .isGreaterThan(ecFileSize);
    }

    @Test
    public void testOwnerStatsCacheMasksModeBitsAndCachesLookups() throws IOException {
        // Mode bits (low 16 bits) are stripped while preserving user (bits 40..63) and group (bits 16..39)
        long highBits = 0x8001_0000_0002_0000L; // includes sign bit (bit 63)
        assertThat(FsImageReporter.OwnerStatsCache.permissionKey(highBits | 0644L))
                .isEqualTo(FsImageReporter.OwnerStatsCache.permissionKey(highBits | 0755L))
                .isEqualTo(FsImageReporter.OwnerStatsCache.permissionKey(highBits | 01777L))
                .isEqualTo(0x0000_8001_0000_0002L);
        assertThat(FsImageReporter.OwnerStatsCache.permissionKey(highBits | 0644L))
                .isNotEqualTo(FsImageReporter.OwnerStatsCache.permissionKey((highBits + (1L << 16)) | 0644L));

        final FsImageData fsImageData;
        try (RandomAccessFile file = new RandomAccessFile("src/test/resources/fsimage_0001", "r")) {
            fsImageData = new FsImageLoader.Builder()
                    .build()
                    .load(file);
        }

        FsImageProto.INodeSection.INode dirInode = fsImageData.getINodeFromPath("/datalake");
        FsImageProto.INodeSection.INode fileInode = fsImageData.getINodeFromPath("/datalake/asset2/test_1KiB.img");
        long dirPerm = dirInode.getDirectory().getPermission();
        long filePerm = fileInode.getFile().getPermission();

        // Construct a permission with the same user/group as dirPerm but a different mode
        long sameOwnerDifferentMode = (dirPerm & ~0xFFFFL) | ((dirPerm & 0xFFFFL) ^ 0111L);
        assertThat(sameOwnerDifferentMode).isNotEqualTo(dirPerm);

        FsImageReporter.Report report = new FsImageReporter.Report(new Config());
        try (FsImageReporter.OwnerStatsCache cache = new FsImageReporter.OwnerStatsCache(fsImageData, report)) {
            FsImageReporter.OwnerStats first = cache.get(dirPerm);
            FsImageReporter.OwnerStats second = cache.get(sameOwnerDifferentMode);
            assertThat(second).isSameAs(first);
            assertThat(first.userStats().userName)
                    .isEqualTo(fsImageData.getPermissionStatus(dirPerm).getUserName());
            assertThat(first.groupStats().groupName)
                    .isEqualTo(fsImageData.getPermissionStatus(dirPerm).getGroupName());

            FsImageReporter.OwnerStats fileOwner = cache.get(filePerm);
            assertThat(fileOwner.userStats().userName)
                    .isEqualTo(fsImageData.getPermissionStatus(filePerm).getUserName());
            assertThat(fileOwner.groupStats().groupName)
                    .isEqualTo(fsImageData.getPermissionStatus(filePerm).getGroupName());
        }
    }
}
