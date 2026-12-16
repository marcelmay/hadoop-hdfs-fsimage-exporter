package de.m3y.prometheus.exporter.fsimage;

import de.m3y.hadoop.hdfs.hfsa.core.FsImageData;
import de.m3y.hadoop.hdfs.hfsa.core.FsVisitor;
import de.m3y.hadoop.hdfs.hfsa.util.FsUtil;
import io.prometheus.client.Gauge;
import io.prometheus.client.Histogram;
import io.prometheus.client.SimpleCollector;
import io.prometheus.client.Summary;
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
import static de.m3y.prometheus.exporter.fsimage.FsImageCollector.MetricFamilySamples;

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

        void update(AbstractFileSystemStats fsStats, String... labelValues) {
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

        void collect(List<MetricFamilySamples> mfs) {
            mfs.addAll(sumDirs.collect());
            mfs.addAll(sumBlocks.collect());
            mfs.addAll(sumLinks.collect());
        }
    }

    sealed interface MetricAdapter permits HistogramMetricAdapter, SummaryMetricAdapter {
        void observe(long metricValue);

        long count();
    }

    record HistogramMetricAdapter(Histogram.Child child) implements MetricAdapter {
        @Override
        public void observe(long metricValue) {
            child.observe(metricValue);
        }

        @Override
        public long count() {
            double[] buckets = child.get().buckets;
            return buckets.length == 0 ? 0L : (long) buckets[buckets.length - 1];
        }
    }

    record SummaryMetricAdapter(Summary.Child child) implements MetricAdapter {
        @Override
            public void observe(long metricValue) {
                child.observe(metricValue);
            }

            @Override
            public long count() {
                return (long) child.get().count;
            }
        }

    abstract static class AbstractFileSystemStats {
        final LongAdder sumDirectories = new LongAdder();
        final LongAdder sumBlocks = new LongAdder();
        final LongAdder sumSymLinks = new LongAdder();
        final MetricAdapter fileSize;
        final MetricAdapter fileConsumedSize;

        protected AbstractFileSystemStats(MetricAdapter fileSize, MetricAdapter fileConsumedSize) {
            this.fileSize = fileSize;
            this.fileConsumedSize = fileConsumedSize;
        }
    }

    static class OverallStats extends AbstractFileSystemStats {
        final Summary replication;

        OverallStats(MetricAdapter fileSize, MetricAdapter fileConsumedSize,
                     Summary replication) {
            super(fileSize, fileConsumedSize);
            this.replication = replication;
        }
        // No additional attributes, for now.
    }

    static class UserStats extends AbstractFileSystemStats {
        final String userName;
        final MetricAdapter replication;

        UserStats(String userName, MetricAdapter fileSize, MetricAdapter fileConsumedSize,
                  MetricAdapter replication) {
            super(fileSize, fileConsumedSize);
            this.userName = userName;
            this.replication = replication;
        }
    }

    static class GroupStats extends AbstractFileSystemStats {
        final String groupName;

        GroupStats(String groupName, MetricAdapter fileSize, MetricAdapter fileConsumedSize) {
            super(fileSize, fileConsumedSize);
            this.groupName = groupName;
        }
    }

    static class PathStats extends AbstractFileSystemStats {
        final String path;

        PathStats(String path, MetricAdapter fileSize, MetricAdapter fileConsumedSize) {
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
        final SimpleCollector<?> overallFileSizeDistribution;
        final SimpleCollector<?> overallConsumedFileSizeDistribution;
        final Summary overallReplication;
        // Group stats
        final Map<String, GroupStats> groupStats;
        final FsMetrics groupFsMetrics;
        final SimpleCollector<?> groupFileSizeDistribution;
        final Summary groupConsumedFileSize;
        final Function<String, GroupStats> createGroupStats;
        // User stats
        final Map<String, UserStats> userStats;
        final FsMetrics userFsMetrics;
        final SimpleCollector<?> userFileSizeDistribution;
        final Summary userConsumedFileSize;
        final Function<String, UserStats> createUserStat;
        final Summary userReplication;
        // Path stats
        final Map<String, PathStats> pathStats;
        final FsMetrics pathFsMetrics;
        final SimpleCollector<?> pathFileSizeDistribution;
        final Summary pathConsumedFileSize;
        final Function<String, PathStats> createPathStat;
        // Path sets
        final Map<String, PathStats> pathSetStats;
        final FsMetrics pathSetFsMetrics;
        final SimpleCollector<?> pathSetFileSizeDistribution;
        final Summary pathSetConsumedFileSize;
        final Function<String, PathStats> createPathSetStat;
        // Pre-collected immutable snapshot of all report metrics
        private List<MetricFamilySamples> cachedMetricFamilySamples;

        Report(Config config) {
            groupStats = new ConcurrentHashMap<>();
            userStats = new ConcurrentHashMap<>();
            pathStats = new ConcurrentHashMap<>();
            pathSetStats = new ConcurrentHashMap<>();

            double[] configuredBuckets = config.getFileSizeDistributionBucketsAsDoubles();

            // Overall
            overallFsMetrics = new FsMetrics(METRIC_PREFIX);
            Histogram overallHistogram = Histogram.build()
                    .name(METRIC_PREFIX + FSIZE)
                    .buckets(configuredBuckets)
                    .help("Overall file size distribution")
                    .create();
            Histogram overallCHistogram = Histogram.build()
                    .name(METRIC_PREFIX + CSIZE)
                    .buckets(configuredBuckets)
                    .help("Overall consumed file size distribution")
                    .create();
            overallFileSizeDistribution = overallHistogram;
            overallConsumedFileSizeDistribution = overallCHistogram;
            overallReplication = Summary.build()
                    .name(METRIC_PREFIX + REPLICATION)
                    .help("Overall file replication").create();
            overallStats = new OverallStats(new HistogramMetricAdapter(overallHistogram.labels()),
                    new HistogramMetricAdapter(overallCHistogram.labels()), overallReplication);

            // Group
            groupFsMetrics = new FsMetrics(METRIC_PREFIX_GROUP, new String[]{LABEL_GROUP_NAME});
            groupConsumedFileSize = Summary.build()
                    .name(METRIC_PREFIX_GROUP + CSIZE)
                    .labelNames(LABEL_GROUP_NAME)
                    .help("Per group consumed file size and file count").create();
            if (config.isSkipFileDistributionForGroupStats()) {
                Summary summary = Summary.build()
                        .name(METRIC_PREFIX_GROUP + FSIZE)
                        .labelNames(LABEL_GROUP_NAME)
                        .help("Per group file size and file count").create();
                createGroupStats = groupName -> new GroupStats(groupName,
                        new SummaryMetricAdapter(summary.labels(groupName)),
                        new SummaryMetricAdapter(groupConsumedFileSize.labels(groupName)));
                groupFileSizeDistribution = summary;
            } else {
                Histogram histogram = Histogram.build()
                        .name(METRIC_PREFIX_GROUP + FSIZE)
                        .labelNames(LABEL_GROUP_NAME)
                        .buckets(configuredBuckets)
                        .help("Per group file size distribution.").create();
                createGroupStats = groupName -> new GroupStats(groupName,
                        new HistogramMetricAdapter(histogram.labels(groupName)),
                        new SummaryMetricAdapter(groupConsumedFileSize.labels(groupName)));
                groupFileSizeDistribution = histogram;
            }

            // User
            userFsMetrics = new FsMetrics(METRIC_PREFIX_USER, new String[]{LABEL_USER_NAME});
            userReplication = Summary.build()
                    .name(METRIC_PREFIX_USER + REPLICATION)
                    .labelNames(LABEL_USER_NAME)
                    .help("Per user file replication").create();
            userConsumedFileSize = Summary.build()
                    .name(METRIC_PREFIX_USER + CSIZE)
                    .labelNames(LABEL_USER_NAME)
                    .help("Per user consumed file size and file count").create();
            if (config.isSkipFileDistributionForUserStats()) {
                Summary summary = Summary.build()
                        .name(METRIC_PREFIX_USER + FSIZE)
                        .labelNames(LABEL_USER_NAME)
                        .help("Per user file size and file count").create();
                createUserStat = userName -> new UserStats(userName,
                        new SummaryMetricAdapter(summary.labels(userName)),
                        new SummaryMetricAdapter(userConsumedFileSize.labels(userName)),
                        new SummaryMetricAdapter(userReplication.labels(userName)));
                userFileSizeDistribution = summary;
            } else {
                Histogram histogram = Histogram.build()
                        .name(METRIC_PREFIX_USER + FSIZE)
                        .labelNames(LABEL_USER_NAME)
                        .buckets(configuredBuckets)
                        .help("Per user file size distribution").create();
                createUserStat = userName -> new UserStats(userName,
                        new HistogramMetricAdapter(histogram.labels(userName)),
                        new SummaryMetricAdapter(userConsumedFileSize.labels(userName)),
                        new SummaryMetricAdapter(userReplication.labels(userName)));
                userFileSizeDistribution = histogram;
            }

            // Paths
            pathFsMetrics = new FsMetrics(METRIC_PREFIX_PATH, new String[]{LABEL_PATH});
            pathConsumedFileSize = Summary.build()
                    .name(METRIC_PREFIX_PATH + CSIZE)
                    .labelNames(LABEL_PATH)
                    .help("Path specific consumed file size and file count").create();
            if (config.isSkipFileDistributionForPathStats()) {
                Summary summary = Summary.build()
                        .name(METRIC_PREFIX_PATH + FSIZE)
                        .labelNames(LABEL_PATH)
                        .help("Path specific file size and file count").create();
                createPathStat = path -> new PathStats(path,
                        new SummaryMetricAdapter(summary.labels(path)),
                        new SummaryMetricAdapter(pathConsumedFileSize.labels(path)));
                pathFileSizeDistribution = summary;
            } else {
                Histogram histogram = Histogram.build()
                        .name(METRIC_PREFIX_PATH + FSIZE)
                        .buckets(configuredBuckets)
                        .labelNames(LABEL_PATH)
                        .help("Path specific file size distribution").create();
                createPathStat = path -> new PathStats(path,
                        new HistogramMetricAdapter(histogram.labels(path)),
                        new SummaryMetricAdapter(pathConsumedFileSize.labels(path)));
                pathFileSizeDistribution = histogram;
            }

            // Path sets
            pathSetFsMetrics = new FsMetrics(METRIC_PREFIX_PATH_SET, new String[]{LABEL_PATH_SET});
            pathSetConsumedFileSize = Summary.build()
                    .name(METRIC_PREFIX_PATH_SET + CSIZE)
                    .labelNames(LABEL_PATH_SET)
                    .help("Path set specific consumed file size and file count").create();
            if (config.isSkipFileDistributionForPathSetStats()) {
                Summary summary = Summary.build()
                        .name(METRIC_PREFIX_PATH_SET + FSIZE)
                        .labelNames(LABEL_PATH_SET)
                        .help("Path set specific file size and file count").create();
                createPathSetStat = path -> new PathStats(path,
                        new SummaryMetricAdapter(summary.labels(path)),
                        new SummaryMetricAdapter(pathSetConsumedFileSize.labels(path)));
                pathSetFileSizeDistribution = summary;
            } else {
                Histogram histogram = Histogram.build()
                        .name(METRIC_PREFIX_PATH_SET + FSIZE)
                        .buckets(configuredBuckets)
                        .labelNames(LABEL_PATH_SET)
                        .help("Path set specific file size distribution").create();
                createPathSetStat = path -> new PathStats(path,
                        new HistogramMetricAdapter(histogram.labels(path)),
                        new SummaryMetricAdapter(pathSetConsumedFileSize.labels(path)));
                pathSetFileSizeDistribution = histogram;
            }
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

            List<MetricFamilySamples> samples = new ArrayList<>();
            collectUncached(samples);
            cachedMetricFamilySamples = List.copyOf(samples);
        }

        private void collectUncached(List<MetricFamilySamples> mfs) {
            overallFsMetrics.collect(mfs);
            userFsMetrics.collect(mfs);
            groupFsMetrics.collect(mfs);
            if (hasPathStats()) {
                pathFsMetrics.collect(mfs);
            }
            if (hasPathSetStats()) {
                pathSetFsMetrics.collect(mfs);
            }

            mfs.addAll(overallFileSizeDistribution.collect());
            mfs.addAll(overallConsumedFileSizeDistribution.collect());
            mfs.addAll(overallReplication.collect());

            mfs.addAll(groupFileSizeDistribution.collect());
            mfs.addAll(groupConsumedFileSize.collect());

            mfs.addAll(userFileSizeDistribution.collect());
            mfs.addAll(userConsumedFileSize.collect());
            mfs.addAll(userReplication.collect());

            if (hasPathStats()) {
                mfs.addAll(pathFileSizeDistribution.collect());
                mfs.addAll(pathConsumedFileSize.collect());
            }
            if (hasPathSetStats()) {
                mfs.addAll(pathSetFileSizeDistribution.collect());
                mfs.addAll(pathSetConsumedFileSize.collect());
            }
        }

        public void collect(List<MetricFamilySamples> mfs) {
            if (null == cachedMetricFamilySamples) {
                throw new IllegalStateException("Report metrics have not been finalized");
            }
            mfs.addAll(cachedMetricFamilySamples);
        }

        boolean hasPathStats() {
            return null != pathStats && !pathStats.isEmpty();
        }

        boolean hasPathSetStats() {
            return null != pathSetStats && !pathSetStats.isEmpty();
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
                            p, pathStats.fileSize.count(),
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
                        entry.getKey(), pathStats.fileSize.count(),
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
