package de.m3y.prometheus.exporter.fsimage;

import java.util.*;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;

import de.m3y.hadoop.hdfs.hfsa.util.IECBinary;

/**
 * Config options for collector.
 */
public class Config {
    /**
     * Default maximum seconds a scrape waits for the initial FSImage report before returning operational metrics only.
     */
    public static final int DEFAULT_INITIAL_LOAD_WAIT_TIMEOUT_SECONDS = 2;

    /**
     * Default file size distribution bucket limits.
     */
    private static final List<String> DEFAULT_FILE_SIZE_DISTRIBUTION_BUCKETS =
            List.of("0", "1 MiB", "32 MiB", "64 MiB", "128 MiB", "1 GiB", "10 GiB");

    /**
     * Path where HDFS NameNode stores fsimage file snapshots
     */
    private String fsImagePath;
    /**
     * A list of paths to report statistics for.
     * <p>
     * Paths can contain a regexp postfix, like "/users/ab.*", for matching direct child directories
     */
    private Set<String> paths;
    /**
     * Path sets are grouped paths by an identifier.
     *
     * @see #paths
     */
    private Map<String, List<String>> pathSets;

    /**
     * Skip file size distribution for group stats.
     */
    private boolean skipFileDistributionForGroupStats = false;
    /**
     * Skip file size distribution for user stats.
     */
    private boolean skipFileDistributionForUserStats = false;
    /**
     * Skip file size distribution for path based stats.
     */
    private boolean skipFileDistributionForPathStats = false;
    /**
     * Skip file size distribution for path set based stats.
     */
    private boolean skipFileDistributionForPathSetStats = false;
    /**
     * File size distribution buckets, supporting IEC units of KiB, MiB, GiB, TiB, PiB
     */
    private List<String> fileSizeDistributionBuckets = DEFAULT_FILE_SIZE_DISTRIBUTION_BUCKETS;
    /**
     * Maximum seconds a scrape waits for the initial FSImage report before returning operational metrics only.
     * Set to 0 to return immediately without waiting during initial FSImage loading.
     */
    private int initialLoadWaitTimeoutSeconds = DEFAULT_INITIAL_LOAD_WAIT_TIMEOUT_SECONDS;

    public String getFsImagePath() {
        return fsImagePath;
    }

    public void setFsImagePath(String fsImagePath) {
        this.fsImagePath = fsImagePath;
    }

    public Set<String> getPaths() {
        return paths;
    }

    public void setPaths(Set<String> paths) {
        this.paths = paths;
    }

    public boolean hasPaths() {
        return null != paths && !paths.isEmpty();
    }

    public boolean isSkipFileDistributionForPathStats() {
        return skipFileDistributionForPathStats;
    }

    public void setSkipFileDistributionForPathStats(boolean skipFileDistributionForPathStats) {
        this.skipFileDistributionForPathStats = skipFileDistributionForPathStats;
    }

    public boolean isSkipFileDistributionForGroupStats() {
        return skipFileDistributionForGroupStats;
    }

    public void setSkipFileDistributionForGroupStats(boolean skipFileDistributionForGroupStats) {
        this.skipFileDistributionForGroupStats = skipFileDistributionForGroupStats;
    }

    public boolean isSkipFileDistributionForUserStats() {
        return skipFileDistributionForUserStats;
    }

    public void setSkipFileDistributionForUserStats(boolean skipFileDistributionForUserStats) {
        this.skipFileDistributionForUserStats = skipFileDistributionForUserStats;
    }

    public Map<String, List<String>> getPathSets() {
        return pathSets;
    }

    public void setPathSets(Map<String, List<String>> pathSets) {
        this.pathSets = pathSets;
    }

    public boolean hasPathSets() {
        return pathSets != null && !pathSets.isEmpty();
    }

    public boolean isSkipFileDistributionForPathSetStats() {
        return skipFileDistributionForPathSetStats;
    }

    public void setSkipFileDistributionForPathSetStats(boolean skipFileDistributionForPathSetStats) {
        this.skipFileDistributionForPathSetStats = skipFileDistributionForPathSetStats;
    }

    public List<String> getFileSizeDistributionBuckets() {
        return fileSizeDistributionBuckets;
    }

    public void setFileSizeDistributionBuckets(List<String> fileSizeDistributionBuckets) {
        this.fileSizeDistributionBuckets = fileSizeDistributionBuckets;
    }

    public double[] getFileSizeDistributionBucketsAsDoubles() {
        return getFileSizeDistributionBuckets().stream().mapToDouble(IECBinary::parse).toArray();
    }

    public int getInitialLoadWaitTimeoutSeconds() {
        return initialLoadWaitTimeoutSeconds;
    }

    public void setInitialLoadWaitTimeoutSeconds(int initialLoadWaitTimeoutSeconds) {
        this.initialLoadWaitTimeoutSeconds = initialLoadWaitTimeoutSeconds;
    }

    /**
     * Validates this configuration and fails fast with {@link IllegalArgumentException} on invalid values.
     */
    public void validate() {
        if (null == fsImagePath || fsImagePath.isBlank()) {
            throw new IllegalArgumentException(
                    "Please set the directory location to the FSImage snapshots (fsImagePath)");
        }
        if (initialLoadWaitTimeoutSeconds < 0) {
            throw new IllegalArgumentException(
                    "initialLoadWaitTimeoutSeconds must be >= 0: " + initialLoadWaitTimeoutSeconds);
        }
        validateFileSizeDistributionBuckets();
        validatePaths();
        validatePathSets();
    }

    private void validateFileSizeDistributionBuckets() {
        if (null == fileSizeDistributionBuckets || fileSizeDistributionBuckets.isEmpty()) {
            throw new IllegalArgumentException("fileSizeDistributionBuckets must not be null or empty");
        }
        double previous = Double.NEGATIVE_INFINITY;
        for (String bucket : fileSizeDistributionBuckets) {
            if (null == bucket || bucket.isBlank()) {
                throw new IllegalArgumentException(
                        "fileSizeDistributionBuckets must not contain null or blank values");
            }
            final double value;
            try {
                value = IECBinary.parse(bucket);
            } catch (RuntimeException e) {
                throw new IllegalArgumentException(
                        "Invalid fileSizeDistributionBuckets value '" + bucket + "': " + e.getMessage(), e);
            }
            if (value < 0) {
                throw new IllegalArgumentException(
                        "fileSizeDistributionBuckets must not contain negative values: " + bucket);
            }
            if (value <= previous) {
                throw new IllegalArgumentException(
                        "fileSizeDistributionBuckets must be in strictly ascending order: "
                                + fileSizeDistributionBuckets);
            }
            previous = value;
        }
    }

    private void validatePaths() {
        if (null == paths) {
            return;
        }
        for (String path : paths) {
            validatePathPattern("paths", path);
        }
    }

    private void validatePathSets() {
        if (null == pathSets) {
            return;
        }
        for (Map.Entry<String, List<String>> entry : pathSets.entrySet()) {
            String key = entry.getKey();
            if (null == key || key.isBlank()) {
                throw new IllegalArgumentException("pathSets must not contain null or blank keys");
            }
            List<String> setPaths = entry.getValue();
            if (null == setPaths || setPaths.isEmpty()) {
                throw new IllegalArgumentException(
                        "pathSets entry '" + key + "' must not be null or empty");
            }
            for (String path : setPaths) {
                validatePathPattern("pathSets['" + key + "']", path);
            }
        }
    }

    private static void validatePathPattern(String source, String path) {
        if (null == path || path.isBlank()) {
            throw new IllegalArgumentException(source + " must not contain null or blank paths");
        }
        if (!path.startsWith("/")) {
            throw new IllegalArgumentException(source + " entry '" + path + "' must start with '/'");
        }
        String[] parts = path.split("/");
        for (int i = 1; i < parts.length; i++) {
            String part = parts[i];
            if (!part.isEmpty()) {
                try {
                    Pattern.compile(part);
                } catch (PatternSyntaxException e) {
                    throw new IllegalArgumentException(
                            "Invalid regex in " + source + " entry '" + path + "' (segment '" + part + "'): "
                                    + e.getMessage(), e);
                }
            }
        }
    }
}
