package de.m3y.prometheus.exporter.fsimage;

import de.m3y.hadoop.hdfs.hfsa.core.FsImageData;
import de.m3y.hadoop.hdfs.hfsa.core.FsImageLoader;
import org.apache.log4j.Level;
import org.apache.log4j.Logger;
import org.junit.Test;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.infra.Blackhole;
import org.openjdk.jmh.profile.GCProfiler;
import org.openjdk.jmh.results.format.ResultFormatType;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.ChainedOptionsBuilder;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;
import org.openjdk.jmh.runner.options.TimeValue;
import org.yaml.snakeyaml.Yaml;

import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.RandomAccessFile;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

/**
 * JMH benchmarks targeting {@link FsImageReporter#computeStatsReport(FsImageData, Config)}
 * and {@link FsImageReporter#expandPaths(FsImageData, java.util.Collection)}.
 * <p>
 * Defaults to {@code config-benchmark.yml} and its configured FSImage fixture, and can be
 * overridden via system properties:
 * <ul>
 *     <li>{@code -Dbenchmark.config=<path-to-yml>}</li>
 *     <li>{@code -Dbenchmark.fsimage=<path-to-fsimage-file-or-dir>}</li>
 *     <li>{@code -Dbenchmark.warmupIterations=<int>} (default: 2)</li>
 *     <li>{@code -Dbenchmark.measurementIterations=<int>} (default: 5)</li>
 *     <li>{@code -Dbenchmark.iterationSeconds=<int>} (default: 3)</li>
 *     <li>{@code -Dbenchmark.forks=<int>} (default: 1)</li>
 *     <li>{@code -Dbenchmark.xmx=<heap-size>} (default: 512m)</li>
 * </ul>
 */
public class FsImageReporterBenchmarkIT {

    private static final String PROP_CONFIG = "benchmark.config";
    private static final String PROP_FSIMAGE = "benchmark.fsimage";
    private static final String PROP_WARMUP_ITERATIONS = "benchmark.warmupIterations";
    private static final String PROP_MEASUREMENT_ITERATIONS = "benchmark.measurementIterations";
    private static final String PROP_ITERATION_SECONDS = "benchmark.iterationSeconds";
    private static final String PROP_FORKS = "benchmark.forks";
    private static final String PROP_XMX = "benchmark.xmx";

    @State(Scope.Benchmark)
    public static class ReporterState {
        FsImageData fsImageData;
        Config fullConfig;
        Config overallOnlyConfig;

        @Setup(org.openjdk.jmh.annotations.Level.Trial)
        public void setUp() throws IOException {
            // Suppress per-directory DEBUG/INFO log noise during benchmark iterations
            Logger.getRootLogger().setLevel(Level.WARN);

            fullConfig = loadConfig();
            overallOnlyConfig = copyWithoutPaths(fullConfig);

            Path fsImageFile = resolveFsImageFile(fullConfig);
            try (RandomAccessFile raf = new RandomAccessFile(fsImageFile.toFile(), "r")) {
                fsImageData = new FsImageLoader.Builder()
                        .parallel()
                        .build()
                        .load(raf);
            }
        }

        private static Config loadConfig() throws IOException {
            String configPath = System.getProperty(PROP_CONFIG);
            if (configPath != null && !configPath.isBlank()) {
                try (Reader reader = Files.newBufferedReader(Path.of(configPath), StandardCharsets.UTF_8)) {
                    return new Yaml().loadAs(reader, Config.class);
                }
            }
            InputStream resource = Objects.requireNonNull(
                    Thread.currentThread().getContextClassLoader().getResourceAsStream("config-benchmark.yml"),
                    "Missing classpath resource config-benchmark.yml");
            try (Reader reader = new InputStreamReader(resource, StandardCharsets.UTF_8)) {
                return new Yaml().loadAs(reader, Config.class);
            }
        }

        private static Config copyWithoutPaths(Config source) {
            Config copy = new Config();
            copy.setFsImagePath(source.getFsImagePath());
            copy.setSkipFileDistributionForGroupStats(source.isSkipFileDistributionForGroupStats());
            copy.setSkipFileDistributionForUserStats(source.isSkipFileDistributionForUserStats());
            copy.setSkipFileDistributionForPathStats(source.isSkipFileDistributionForPathStats());
            copy.setSkipFileDistributionForPathSetStats(source.isSkipFileDistributionForPathSetStats());
            copy.setFileSizeDistributionBuckets(source.getFileSizeDistributionBuckets());
            return copy;
        }

        private static Path resolveFsImageFile(Config config) throws IOException {
            String override = System.getProperty(PROP_FSIMAGE);
            Path path = Path.of((override != null && !override.isBlank()) ? override : config.getFsImagePath());
            if (Files.isDirectory(path)) {
                return FsImageWatcher.findLatestFSImageFile(path);
            }
            if (!Files.isRegularFile(path)) {
                throw new IllegalArgumentException("Configured FSImage does not exist: " + path.toAbsolutePath());
            }
            return path;
        }
    }

    @Benchmark
    public void computeStatsReportOverallOnly(Blackhole blackhole, ReporterState state) throws IOException {
        blackhole.consume(FsImageReporter.computeStatsReport(state.fsImageData, state.overallOnlyConfig));
    }

    @Benchmark
    public void computeStatsReportWithPathsAndPathSets(Blackhole blackhole, ReporterState state) throws IOException {
        blackhole.consume(FsImageReporter.computeStatsReport(state.fsImageData, state.fullConfig));
    }

    @Benchmark
    public void expandPaths(Blackhole blackhole, ReporterState state) throws IOException {
        blackhole.consume(FsImageReporter.expandPaths(state.fsImageData, state.fullConfig.getPaths()));
    }

    @Test
    public void runReportBenchmarks() throws IOException, RunnerException {
        Files.createDirectories(Path.of("target/jmh-reports"));

        int warmupIterations = Integer.getInteger(PROP_WARMUP_ITERATIONS, 2);
        int measurementIterations = Integer.getInteger(PROP_MEASUREMENT_ITERATIONS, 5);
        int iterationSeconds = Integer.getInteger(PROP_ITERATION_SECONDS, 3);
        int forks = Integer.getInteger(PROP_FORKS, 1);
        String xmx = System.getProperty(PROP_XMX, "512m");

        List<String> jvmArgs = new ArrayList<>();
        jvmArgs.add("-XX:+UseG1GC");
        jvmArgs.add("-Xmx" + xmx);
        forwardSystemProperty(jvmArgs, PROP_CONFIG);
        forwardSystemProperty(jvmArgs, PROP_FSIMAGE);

        ChainedOptionsBuilder builder = new OptionsBuilder()
                .include(getClass().getName())
                .warmupIterations(warmupIterations)
                .warmupTime(TimeValue.seconds(iterationSeconds))
                .measurementIterations(measurementIterations)
                .measurementTime(TimeValue.seconds(iterationSeconds))
                .mode(Mode.AverageTime)
                .timeUnit(TimeUnit.MILLISECONDS)
                .addProfiler(GCProfiler.class)
                .jvmArgs(jvmArgs.toArray(String[]::new))
                .shouldDoGC(true)
                .shouldFailOnError(true)
                .forks(forks)
                .resultFormat(ResultFormatType.JSON)
                .result("target/jmh-reports/" + getClass().getSimpleName() + ".json");

        Options opt = builder.build();
        new Runner(opt).run();
    }

    private static void forwardSystemProperty(List<String> jvmArgs, String propertyName) {
        String value = System.getProperty(propertyName);
        if (value != null && !value.isBlank()) {
            jvmArgs.add("-D" + propertyName + "=" + value);
        }
    }
}
