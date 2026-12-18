package de.m3y.prometheus.exporter.fsimage;

import de.m3y.hadoop.hdfs.hfsa.core.FsImageData;
import de.m3y.hadoop.hdfs.hfsa.core.FsVisitor;
import de.m3y.hadoop.hdfs.hfsa.util.FsUtil;
import io.prometheus.metrics.core.datapoints.DistributionDataPoint;
import io.prometheus.metrics.core.metrics.Gauge;
import io.prometheus.metrics.core.metrics.Histogram;
import io.prometheus.metrics.core.metrics.StatefulMetric;
import io.prometheus.metrics.core.metrics.Summary;
import io.prometheus.metrics.model.snapshots.MetricSnapshot;
import it.unimi.dsi.fastutil.longs.Long2ObjectOpenHashMap;
import org.apache.hadoop.fs.permission.PermissionStatus;
import org.apache.hadoop.hdfs.server.namenode.FsImageProto;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Function;
import java.util.regex.Pattern;

import static de.m3y.prometheus.exporter.fsimage.FsImageCollector.METRIC_PREFIX;

/**
 * Generates a report for a loaded FSImage.
 */
public class FsImageReporter {
    private static final Logger LOG = LoggerFactory.getLogger(FsImageReporter.class);

    private static final String METRIC_POSTFIX_DIRS = "dirs";
    private static final String METRIC_POSTFIX_BLOCKS = "blocks";
    private static final String METRIC_POSTFIX_LINKS = "links";
    static final String FSIZE = "fsize";
    static final String CSIZE = "csize";
    static final String REPLICATION = "replication";
    static final String METRIC_PREFIX_USER = METRIC_PREFIX + "user_";
    static final String LABEL_USER_NAME = "user_name";
    static final String METRIC_PREFIX_GROUP = METRIC_PREFIX + "group_";
    static final String LABEL_GROUP_NAME = "group_name";
    static final String METRIC_PREFIX_PATH = METRIC_PREFIX + "path_";
    static final String LABEL_PATH = "path";
    static final String METRIC_PREFIX_PATH_SET = METRIC_PREFIX + "path_set_";
    static final String LABEL_PATH_SET = "path_set";

    private static final String HELP_NUMBER_OF_SYM_LINKS = "Number of sym links.";
    private static final String HELP_NUMBER_OF_DIRECTORIES = "Number of directories.";
    private static final String HELP_NUMBER_OF_BLOCKS = "Number of blocks.";

    static class FsMetrics {
        private static final String[] EMPTY_LABEL_NAMES = new String[]{};
        private final Gauge sumDirs;
        private final Gauge sumLinks;
        private final Gauge sumBlocks;

        FsMetrics(String prefix, String[] labelNames) {
            sumDirs = Gauge.builder()
                    .name(prefix + METRIC_POSTFIX_DIRS)
                    .labelNames(labelNames)
                    .help(HELP_NUMBER_OF_DIRECTORIES)
                    .build();
            sumLinks = Gauge.builder()
                    .name(prefix + METRIC_POSTFIX_LINKS)
                    .labelNames(labelNames)
                    .help(HELP_NUMBER_OF_SYM_LINKS)
                    .build();
            sumBlocks = Gauge.builder()
                    .name(prefix + METRIC_POSTFIX_BLOCKS)
                    .labelNames(labelNames)
                    .help(HELP_NUMBER_OF_BLOCKS)
                    .build();
        }

        FsMetrics(String prefix) {
            this(prefix, EMPTY_LABEL_NAMES);
        }

        void update(AbstractFileSystemStats fsStats, String... labelValues) {
            if (null == labelValues || labelValues.length == 0) {
                sumDirs.set(fsStats.sumDirectories.doubleValue());
                sumLinks.set(fsStats.sumSymLinks.doubleValue());
                sumBlocks.set(fsStats.sumBlocks.doubleValue());
            } else {
                sumDirs.labelValues(labelValues).set(fsStats.sumDirectories.doubleValue());
                sumLinks.labelValues(labelValues).set(fsStats.sumSymLinks.doubleValue());
                sumBlocks.labelValues(labelValues).set(fsStats.sumBlocks.doubleValue());
            }
        }

        void collect(List<MetricSnapshot> snapshots) {
            snapshots.add(sumDirs.collect());
            snapshots.add(sumBlocks.collect());
            snapshots.add(sumLinks.collect());
        }
    }

    abstract static class AbstractFileSystemStats {
        final LongAdder sumDirectories = new LongAdder();
        final LongAdder sumBlocks = new LongAdder();
        final LongAdder sumSymLinks = new LongAdder();
        final DistributionDataPoint fileSize;
        final DistributionDataPoint fileConsumedSize;

        protected AbstractFileSystemStats(DistributionDataPoint fileSize, DistributionDataPoint fileConsumedSize) {
            this.fileSize = fileSize;
            this.fileConsumedSize = fileConsumedSize;
        }
    }

    static class OverallStats extends AbstractFileSystemStats {
        final DistributionDataPoint replication;

        OverallStats(DistributionDataPoint fileSize, DistributionDataPoint fileConsumedSize,
                     DistributionDataPoint replication) {
            super(fileSize, fileConsumedSize);
            this.replication = replication;
        }
        // No additional attributes, for now.
    }

    static class UserStats extends AbstractFileSystemStats {
        final String userName;
        final DistributionDataPoint replication;

        UserStats(String userName, DistributionDataPoint fileSize, DistributionDataPoint fileConsumedSize,
                  DistributionDataPoint replication) {
            super(fileSize, fileConsumedSize);
            this.userName = userName;
            this.replication = replication;
        }
    }

    static class GroupStats extends AbstractFileSystemStats {
        final String groupName;

        GroupStats(String groupName, DistributionDataPoint fileSize, DistributionDataPoint fileConsumedSize) {
            super(fileSize, fileConsumedSize);
            this.groupName = groupName;
        }
    }

    static class PathStats extends AbstractFileSystemStats {
        final String path;

        PathStats(String path, DistributionDataPoint fileSize, DistributionDataPoint fileConsumedSize) {
            super(fileSize, fileConsumedSize);
            this.path = path;
        }
    }

    record OwnerStats(UserStats userStats, GroupStats groupStats) {
    }

    /**
     * Per-thread cache of resolved {@link UserStats} and {@link GroupStats} keyed by
     * {@code permission >>> 16} (stripping the low 16-bit permission mode from HDFS's
     * {@code PermissionStatusFormat}). Avoids repeated {@link PermissionStatus} /
     * {@code FsPermission} allocations and {@link ConcurrentHashMap} lookups on every inode.
     */
    static final class OwnerStatsCache implements AutoCloseable {
        private final FsImageData fsImageData;
        private final Report report;
        private final Queue<Long2ObjectOpenHashMap<OwnerStats>> threadCaches = new ConcurrentLinkedQueue<>();
        private final ThreadLocal<Long2ObjectOpenHashMap<OwnerStats>> localCache = ThreadLocal.withInitial(() -> {
            Long2ObjectOpenHashMap<OwnerStats> map = new Long2ObjectOpenHashMap<>();
            threadCaches.add(map);
            return map;
        });

        OwnerStatsCache(FsImageData fsImageData, Report report) {
            this.fsImageData = fsImageData;
            this.report = report;
        }

        static long permissionKey(long permission) {
            return permission >>> 16;
        }

        OwnerStats get(long permission) {
            Long2ObjectOpenHashMap<OwnerStats> cache = localCache.get();
            long key = permissionKey(permission);
            OwnerStats stats = cache.get(key);
            if (stats == null) {
                PermissionStatus p = fsImageData.getPermissionStatus(permission);
                GroupStats groupStat = report.groupStats.computeIfAbsent(p.getGroupName(), report.createGroupStats);
                UserStats userStat = report.userStats.computeIfAbsent(p.getUserName(), report.createUserStat);
                stats = new OwnerStats(userStat, groupStat);
                cache.put(key, stats);
            }
            return stats;
        }

        @Override
        public void close() {
            for (Long2ObjectOpenHashMap<OwnerStats> cache : threadCaches) {
                cache.clear();
            }
            threadCaches.clear();
            localCache.remove();
        }
    }

    /**
     * Contains collected statistics for an FSImage.
     */
    static class Report {
        volatile boolean error = false;

        // Overall stats
        final OverallStats overallStats;
        final FsMetrics overallFsMetrics;
        final Histogram overallFileSizeDistribution;
        final Histogram overallConsumedFileSizeDistribution;
        final Summary overallReplication;
        // Group stats
        final Map<String, GroupStats> groupStats;
        final FsMetrics groupFsMetrics;
        final StatefulMetric<DistributionDataPoint, ?> groupFileSizeDistribution;
        final Summary groupConsumedFileSize;
        final Function<String, GroupStats> createGroupStats;
        // User stats
        final Map<String, UserStats> userStats;
        final FsMetrics userFsMetrics;
        final StatefulMetric<DistributionDataPoint, ?> userFileSizeDistribution;
        final Summary userConsumedFileSize;
        final Function<String, UserStats> createUserStat;
        final Summary userReplication;
        // Path stats
        final Map<String, PathStats> pathStats;
        final FsMetrics pathFsMetrics;
        final StatefulMetric<DistributionDataPoint, ?> pathFileSizeDistribution;
        final Summary pathConsumedFileSize;
        final Function<String, PathStats> createPathStat;
        // Path sets
        final Map<String, PathStats> pathSetStats;
        final FsMetrics pathSetFsMetrics;
        final StatefulMetric<DistributionDataPoint, ?> pathSetFileSizeDistribution;
        final Summary pathSetConsumedFileSize;
        final Function<String, PathStats> createPathSetStat;
        // Pre-collected immutable snapshot of all report metrics
        private List<MetricSnapshot> cachedMetricSnapshots;

        Report(Config config) {
            groupStats = new ConcurrentHashMap<>();
            userStats = new ConcurrentHashMap<>();
            pathStats = new ConcurrentHashMap<>();
            pathSetStats = new ConcurrentHashMap<>();

            double[] configuredBuckets = config.getFileSizeDistributionBucketsAsDoubles();

            // Overall
            overallFsMetrics = new FsMetrics(METRIC_PREFIX);
            overallFileSizeDistribution = Histogram.builder()
                    .name(METRIC_PREFIX + FSIZE)
                    .classicOnly()
                    .classicUpperBounds(configuredBuckets)
                    .withoutExemplars()
                    .help("Overall file size distribution")
                    .build();
            overallConsumedFileSizeDistribution = Histogram.builder()
                    .name(METRIC_PREFIX + CSIZE)
                    .classicOnly()
                    .classicUpperBounds(configuredBuckets)
                    .withoutExemplars()
                    .help("Overall consumed file size distribution")
                    .build();
            overallReplication = Summary.builder()
                    .name(METRIC_PREFIX + REPLICATION)
                    .withoutExemplars()
                    .help("Overall file replication")
                    .build();
            overallStats = new OverallStats(
                    overallFileSizeDistribution.labelValues(),
                    overallConsumedFileSizeDistribution.labelValues(),
                    overallReplication.labelValues());

            // Group
            groupFsMetrics = new FsMetrics(METRIC_PREFIX_GROUP, new String[]{LABEL_GROUP_NAME});
            groupConsumedFileSize = Summary.builder()
                    .name(METRIC_PREFIX_GROUP + CSIZE)
                    .labelNames(LABEL_GROUP_NAME)
                    .withoutExemplars()
                    .help("Per group consumed file size and file count")
                    .build();
            groupFileSizeDistribution = createFileSizeMetric(
                    config.isSkipFileDistributionForGroupStats(),
                    METRIC_PREFIX_GROUP + FSIZE,
                    LABEL_GROUP_NAME,
                    "Per group",
                    configuredBuckets);
            createGroupStats = groupName -> new GroupStats(groupName,
                    groupFileSizeDistribution.labelValues(groupName),
                    groupConsumedFileSize.labelValues(groupName));

            // User
            userFsMetrics = new FsMetrics(METRIC_PREFIX_USER, new String[]{LABEL_USER_NAME});
            userReplication = Summary.builder()
                    .name(METRIC_PREFIX_USER + REPLICATION)
                    .labelNames(LABEL_USER_NAME)
                    .withoutExemplars()
                    .help("Per user file replication")
                    .build();
            userConsumedFileSize = Summary.builder()
                    .name(METRIC_PREFIX_USER + CSIZE)
                    .labelNames(LABEL_USER_NAME)
                    .withoutExemplars()
                    .help("Per user consumed file size and file count")
                    .build();
            userFileSizeDistribution = createFileSizeMetric(
                    config.isSkipFileDistributionForUserStats(),
                    METRIC_PREFIX_USER + FSIZE,
                    LABEL_USER_NAME,
                    "Per user",
                    configuredBuckets);
            createUserStat = userName -> new UserStats(userName,
                    userFileSizeDistribution.labelValues(userName),
                    userConsumedFileSize.labelValues(userName),
                    userReplication.labelValues(userName));

            // Paths
            pathFsMetrics = new FsMetrics(METRIC_PREFIX_PATH, new String[]{LABEL_PATH});
            pathConsumedFileSize = Summary.builder()
                    .name(METRIC_PREFIX_PATH + CSIZE)
                    .labelNames(LABEL_PATH)
                    .withoutExemplars()
                    .help("Path specific consumed file size and file count")
                    .build();
            pathFileSizeDistribution = createFileSizeMetric(
                    config.isSkipFileDistributionForPathStats(),
                    METRIC_PREFIX_PATH + FSIZE,
                    LABEL_PATH,
                    "Path specific",
                    configuredBuckets);
            createPathStat = path -> new PathStats(path,
                    pathFileSizeDistribution.labelValues(path),
                    pathConsumedFileSize.labelValues(path));

            // Path sets
            pathSetFsMetrics = new FsMetrics(METRIC_PREFIX_PATH_SET, new String[]{LABEL_PATH_SET});
            pathSetConsumedFileSize = Summary.builder()
                    .name(METRIC_PREFIX_PATH_SET + CSIZE)
                    .labelNames(LABEL_PATH_SET)
                    .withoutExemplars()
                    .help("Path set specific consumed file size and file count")
                    .build();
            pathSetFileSizeDistribution = createFileSizeMetric(
                    config.isSkipFileDistributionForPathSetStats(),
                    METRIC_PREFIX_PATH_SET + FSIZE,
                    LABEL_PATH_SET,
                    "Path set specific",
                    configuredBuckets);
            createPathSetStat = path -> new PathStats(path,
                    pathSetFileSizeDistribution.labelValues(path),
                    pathSetConsumedFileSize.labelValues(path));
        }

        private static StatefulMetric<DistributionDataPoint, ?> createFileSizeMetric(
                boolean skipDistribution, String name, String labelName, String helpPrefix, double[] buckets) {
            if (skipDistribution) {
                return Summary.builder()
                        .name(name)
                        .labelNames(labelName)
                        .withoutExemplars()
                        .help(helpPrefix + " file size and file count")
                        .build();
            }
            return Histogram.builder()
                    .name(name)
                    .labelNames(labelName)
                    .classicOnly()
                    .classicUpperBounds(buckets)
                    .withoutExemplars()
                    .help(helpPrefix + " file size distribution")
                    .build();
        }

        void finalizeMetrics() {
            overallFsMetrics.update(overallStats);
            for (UserStats userStat : userStats.values()) {
                userFsMetrics.update(userStat, userStat.userName);
            }
            for (GroupStats groupStat : groupStats.values()) {
                groupFsMetrics.update(groupStat, groupStat.groupName);
            }
            if (hasPathStats()) {
                for (PathStats pathStat : pathStats.values()) {
                    pathFsMetrics.update(pathStat, pathStat.path);
                }
            }
            if (hasPathSetStats()) {
                for (PathStats pathStat : pathSetStats.values()) {
                    pathSetFsMetrics.update(pathStat, pathStat.path);
                }
            }

            List<MetricSnapshot> snapshots = new ArrayList<>();
            collectUncached(snapshots);
            cachedMetricSnapshots = List.copyOf(snapshots);
        }

        private void collectUncached(List<MetricSnapshot> snapshots) {
            overallFsMetrics.collect(snapshots);
            userFsMetrics.collect(snapshots);
            groupFsMetrics.collect(snapshots);
            if (hasPathStats()) {
                pathFsMetrics.collect(snapshots);
            }
            if (hasPathSetStats()) {
                pathSetFsMetrics.collect(snapshots);
            }

            snapshots.add(overallFileSizeDistribution.collect());
            snapshots.add(overallConsumedFileSizeDistribution.collect());
            snapshots.add(overallReplication.collect());

            snapshots.add(groupFileSizeDistribution.collect());
            snapshots.add(groupConsumedFileSize.collect());

            snapshots.add(userFileSizeDistribution.collect());
            snapshots.add(userConsumedFileSize.collect());
            snapshots.add(userReplication.collect());

            if (hasPathStats()) {
                snapshots.add(pathFileSizeDistribution.collect());
                snapshots.add(pathConsumedFileSize.collect());
            }
            if (hasPathSetStats()) {
                snapshots.add(pathSetFileSizeDistribution.collect());
                snapshots.add(pathSetConsumedFileSize.collect());
            }
        }

        public void collect(List<MetricSnapshot> snapshots) {
            if (null == cachedMetricSnapshots) {
                throw new IllegalStateException("Report metrics have not been finalized");
            }
            snapshots.addAll(cachedMetricSnapshots);
        }

        boolean hasPathStats() {
            return !pathStats.isEmpty();
        }

        boolean hasPathSetStats() {
            return !pathSetStats.isEmpty();
        }

    }

    private FsImageReporter() {
        // Nothing
    }

    static Report computeStatsReport(final FsImageData fsImageData, Config config) throws IOException {
        Report report = new Report(config);
        final OverallStats overallStats = report.overallStats;

        long startNanos = System.nanoTime();
        try (OwnerStatsCache ownerStatsCache = new OwnerStatsCache(fsImageData, report)) {
            new FsVisitor.Builder().parallel().visit(fsImageData, new FsVisitor() {
                @Override
                public void onFile(FsImageProto.INodeSection.INode inode, String path) {
                    FsImageProto.INodeSection.INodeFile f = inode.getFile();
                    OwnerStats ownerStats = ownerStatsCache.get(f.getPermission());

                    final long fileSize = FsUtil.getFileSize(f);
                    final long fileConsumedSize = getConsumedFileSize(f, fileSize);
                    final long fileBlocks = f.getBlocksCount();
                    overallStats.sumBlocks.add(fileBlocks);
                    overallStats.fileSize.observe(fileSize);
                    overallStats.fileConsumedSize.observe(fileConsumedSize);
                    overallStats.replication.observe(f.getReplication());

                    // Group stats
                    final GroupStats groupStat = ownerStats.groupStats();
                    groupStat.sumBlocks.add(fileBlocks);
                    groupStat.fileSize.observe(fileSize);
                    groupStat.fileConsumedSize.observe(fileConsumedSize);

                    // User stats
                    final UserStats userStat = ownerStats.userStats();
                    userStat.sumBlocks.add(fileBlocks);
                    userStat.fileSize.observe(fileSize);
                    userStat.fileConsumedSize.observe(fileConsumedSize);
                    userStat.replication.observe(f.getReplication());
                }

                @Override
                public void onDirectory(FsImageProto.INodeSection.INode inode, String path) {
                    FsImageProto.INodeSection.INodeDirectory d = inode.getDirectory();
                    OwnerStats ownerStats = ownerStatsCache.get(d.getPermission());
                    if (LOG.isDebugEnabled()) {
                        LOG.debug("Visiting directory {}",
                                path + ("/".equals(path) ? "" : "/") + inode.getName().toStringUtf8());
                    }

                    // Group stats
                    ownerStats.groupStats().sumDirectories.increment();

                    // User stats
                    ownerStats.userStats().sumDirectories.increment();

                    overallStats.sumDirectories.increment();
                }

                @Override
                public void onSymLink(FsImageProto.INodeSection.INode inode, String path) {
                    FsImageProto.INodeSection.INodeSymlink d = inode.getSymlink();
                    OwnerStats ownerStats = ownerStatsCache.get(d.getPermission());

                    // Group stats
                    ownerStats.groupStats().sumSymLinks.increment();

                    // User stats
                    ownerStats.userStats().sumSymLinks.increment();

                    overallStats.sumSymLinks.increment();
                }
            });
        }
        LOG.info("Finished computing overall/group/user stats in {}ms",
                TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos));
        if (config.hasPaths()) {
            computePathStats(fsImageData, config, report);
        }
        if (config.hasPathSets()) {
            computePathSetStatsParallel(fsImageData, config, report);
        }

        report.finalizeMetrics();
        return report;
    }

    private static void computePathStats(FsImageData fsImageData, Config config, Report report) throws IOException {
        Set<String> expandedPaths = expandPaths(fsImageData, config.getPaths());
        LOG.info("Expanded paths {} for path stats {}", expandedPaths, config.getPaths());
        long startNanos = System.nanoTime();
        expandedPaths.parallelStream().forEach(p -> {
            try {
                long pathStartNanos = System.nanoTime();
                final PathStats pathStats = report.pathStats.computeIfAbsent(p, report.createPathStat);
                new FsVisitor.Builder().visit(fsImageData, new PathStatVisitor(pathStats), p);
                // Subtract start dir, as only child dirs count
                pathStats.sumDirectories.decrement();
                if (LOG.isDebugEnabled()) {
                    LOG.debug("Finished path stat for {} with {} total number of files in {}ms",
                            p, pathStats.fileSize.getCount(),
                            TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - pathStartNanos));
                }
            } catch (IOException e) {
                LOG.error("Can not traverse {}", p, e);
                report.error = true;
            }
        });
        LOG.info("Finished {} path stats in {}ms", report.pathStats.size(),
                TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos));
    }

    private static void computePathSetStatsParallel(FsImageData fsImageData, Config config, Report report) {
        long startNanos = System.nanoTime();
        config.getPathSets().entrySet().parallelStream().forEach(entry ->
                computePathSetStats(fsImageData, entry, report)
        );
        LOG.info("Finished {} path set stats in {}ms", report.pathSetStats.size(),
                TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos));
    }

    private static void computePathSetStats(FsImageData fsImageData, Map.Entry<String, List<String>> entry, Report report) {
        final FsVisitor.Builder builder = new FsVisitor.Builder();
        try {
            Set<String> expandedPaths = expandPaths(fsImageData, entry.getValue());
            LOG.info("Expanded paths {} for path set stats {}", expandedPaths, entry.getKey());
            long startNanos = System.nanoTime();
            final PathStats pathStats = report.pathSetStats.computeIfAbsent(entry.getKey(), report.createPathSetStat);
            final PathStatVisitor visitor = new PathStatVisitor(pathStats);
            for (String path : expandedPaths) {
                builder.visit(fsImageData, visitor, path);
            }
            // Subtract number of start dirs, as only child dirs count
            pathStats.sumDirectories.add(-expandedPaths.size());
            if (LOG.isDebugEnabled()) {
                LOG.debug("Finished path set stat for {} with {} total number of files in {}ms",
                        entry.getKey(), pathStats.fileSize.getCount(),
                        TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos));
            }
        } catch (IOException e) {
            LOG.error("Can not traverse path set {} using paths {}", entry.getKey(), entry.getValue(), e);
            report.error = true;
        }
    }

    static Set<String> expandPaths(FsImageData fsImageData, Collection<String> paths) throws IOException {
        Set<String> expandedPaths = new HashSet<>();
        for (String path : paths) {
            // If path does not exist, match child directories
            if (!hasDirectory(fsImageData, path)) {
                addMatchingPaths(fsImageData, expandedPaths, path);
            } else { // Existing directory
                expandedPaths.add(path);
            }
        }

        return expandedPaths;
    }

    private static void addMatchingPaths(FsImageData fsImageData, Set<String> expandedPaths, String path)
            throws IOException {
        // 1. Find base path
        //    Example: path= "/foo/bar/.*" -> "/foo/bar/"
        final String[] parts = path.split("/");
        StringBuilder basePath = new StringBuilder("/");
        int i = 1;
        while (i < parts.length) {
            String part = parts[i];
            if (hasDirectory(fsImageData, basePath + part)) {
                i++;
                basePath.append(part).append('/');
            } else break;
        }
        LOG.info("Base path for {} is {}", path, basePath);

        // 2. Expand paths below base path
        Set<String> paths = Set.of(basePath.toString());
        for (int j = i; j < parts.length; j++) {
            String part = parts[j];
            Pattern pattern = Pattern.compile(part);
            Set<String> matchedPaths = new HashSet<>();
            for (String currentPath : paths) {
                try {
                    List<String> childPaths = fsImageData.getChildDirectories(currentPath,
                            iNode -> pattern.matcher(iNode.getName().toStringUtf8()).matches());
                    matchedPaths.addAll(childPaths);
                } catch (FileNotFoundException | NoSuchElementException ex) {
                    LOG.warn("Skipping configured, non-existing path {} for metric computations." +
                            " Check your configuration path/pathSet entries!", currentPath);
                }
            }
            paths = matchedPaths;
        }
        expandedPaths.addAll(paths);
    }
    private static boolean hasDirectory(FsImageData fsImageData, String path) throws IOException {
        if ("/".equals(path)) { // Root always exists
            return true;
        }
        try {
            FsImageProto.INodeSection.INode inode = fsImageData.getINodeFromPath(path);
            return null != inode && inode.getType() == FsImageProto.INodeSection.INode.Type.DIRECTORY;
        } catch (FileNotFoundException | IllegalArgumentException ex) {
            return false;
        }
    }


    static long getConsumedFileSize(FsImageProto.INodeSection.INodeFile f, long fileSize) {
        return f.hasErasureCodingPolicyID()
                ? FsUtil.getConsumedFileSize(f)
                : fileSize * f.getReplication();
    }

    static class PathStatVisitor implements FsVisitor {
        private final PathStats pathStats;

        PathStatVisitor(PathStats pathStats) {
            this.pathStats = pathStats;
        }

        @Override
        public void onFile(FsImageProto.INodeSection.INode inode, String path) {
            FsImageProto.INodeSection.INodeFile f = inode.getFile();
            final long fileSize = FsUtil.getFileSize(f);
            pathStats.sumBlocks.add(f.getBlocksCount());
            pathStats.fileSize.observe(fileSize);
            pathStats.fileConsumedSize.observe(getConsumedFileSize(f, fileSize));
        }

        @Override
        public void onDirectory(FsImageProto.INodeSection.INode inode, String path) {
            pathStats.sumDirectories.increment();
        }

        @Override
        public void onSymLink(FsImageProto.INodeSection.INode inode, String path) {
            pathStats.sumSymLinks.increment();
        }
    }

}
