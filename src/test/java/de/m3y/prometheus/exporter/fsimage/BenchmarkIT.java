package de.m3y.prometheus.exporter.fsimage;

import org.junit.Test;
import org.openjdk.jmh.annotations.*;
import org.openjdk.jmh.infra.Blackhole;
import org.openjdk.jmh.profile.GCProfiler;
import org.openjdk.jmh.results.format.ResultFormatType;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;
import org.yaml.snakeyaml.Yaml;

import java.io.IOException;
import java.io.InputStreamReader;
import java.io.Reader;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

/**
 * Benchmark and stress fsimage exporter
 */
public class BenchmarkIT {

    @State(Scope.Benchmark)
    public static class BenchmarkState {
        WebServer server;
        HttpClient client;
        HttpRequest request;

        @Setup(Level.Trial)
        public void setUp() throws Exception {
            // Configure and run exporter
            Config config;
            try (Reader reader = new InputStreamReader(
                    Thread.currentThread().getContextClassLoader().getResourceAsStream("config-benchmark.yml"))) {
                config = new Yaml().loadAs(reader, Config.class);
            }
            server = new WebServer().configure(config, "localhost", 0);

            // Prepare request fetching
            client = HttpClient.newHttpClient();
            request = HttpRequest.newBuilder(URI.create("http://localhost:" + server.getPort() + "/metrics"))
                    .GET()
                    .build();
        }

        private String getResponse() throws IOException, InterruptedException {
            HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
            return response.body();
        }

        @TearDown
        public void tearDown() {
            if (client != null) {
                client.close();
            }
            if (server != null) {
                server.stop();
            }
        }
    }

    @Benchmark
    public void pollExporter(Blackhole blackhole, BenchmarkState state) throws IOException, InterruptedException {
        blackhole.consume(state.getResponse());
    }

    @Test
    public void runMicroBenchMark() throws IOException, RunnerException {
        Files.createDirectories(Path.of("target/jmh-reports"));
        Options opt = new OptionsBuilder()
                .include(getClass().getName())
                .warmupIterations(2)
                .measurementIterations(10)
                .mode(Mode.AverageTime)
                .timeUnit(TimeUnit.MILLISECONDS)
                .addProfiler(GCProfiler.class)
                .jvmArgs("-server", "-XX:+UseG1GC", "-Xmx256m")
                .shouldDoGC(true)
                .forks(1)
                .resultFormat(ResultFormatType.JSON)
                .result("target/jmh-reports/"+getClass().getSimpleName()+".json")
                .build();

        new Runner(opt).run();
    }

}
