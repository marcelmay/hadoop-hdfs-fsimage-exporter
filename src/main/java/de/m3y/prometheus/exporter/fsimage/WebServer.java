package de.m3y.prometheus.exporter.fsimage;

import io.prometheus.metrics.core.metrics.Info;
import io.prometheus.metrics.exporter.httpserver.HTTPServer;
import io.prometheus.metrics.instrumentation.jvm.JvmMetrics;
import io.prometheus.metrics.model.registry.PrometheusRegistry;
import org.apache.log4j.Level;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.yaml.snakeyaml.Yaml;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

import static org.apache.log4j.Logger.getRootLogger;

public class WebServer {
    private static final Logger LOG = LoggerFactory.getLogger(WebServer.class);
    private static final int HTTP_SERVER_THREADS = 10;
    private static final int HTTP_SERVER_QUEUE_SIZE = 100;

    private final PrometheusRegistry registry;
    private HTTPServer httpServer;
    private FsImageCollector fsImageCollector;
    private final Info buildInfo = Info.builder()
            .name("fsimage_exporter_build_info")
            .help("Hadoop FSImage exporter build info")
            .labelNames("appVersion", "buildTime", "buildScmVersion", "buildScmBranch")
            .build();
    private boolean buildInfoRegistered;

    public WebServer() {
        this(PrometheusRegistry.defaultRegistry);
    }

    WebServer(PrometheusRegistry registry) {
        this.registry = registry;
    }

    WebServer configure(Config config, String address, int port) throws IOException {
        if (null == config) {
            throw new IllegalArgumentException("Configuration must not be null");
        }
        config.validate();
        if (null == address || address.isBlank()) {
            throw new IllegalArgumentException("Bind address must not be null or empty");
        }
        validatePort(port);

        // Exporter own JVM metrics
        JvmMetrics.builder().register(registry);

        // Build info
        buildInfo.setLabelValues(
                BuildMetaInfo.INSTANCE.getVersion(),
                BuildMetaInfo.INSTANCE.getBuildTimeStamp(),
                BuildMetaInfo.INSTANCE.getBuildScmVersion(),
                BuildMetaInfo.INSTANCE.getBuildScmBranch()
        );
        registry.register(buildInfo);
        buildInfoRegistered = true;

        // Configure HTTP server with non-daemon threads so the JVM stays alive
        ExecutorService executorService = new ThreadPoolExecutor(
                HTTP_SERVER_THREADS,
                HTTP_SERVER_THREADS,
                0L,
                TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(HTTP_SERVER_QUEUE_SIZE),
                Thread.ofPlatform().daemon(false).name("prometheus-http-", 1).factory());
        try {
            httpServer = HTTPServer.builder()
                    .hostname(address)
                    .port(port)
                    .registry(registry)
                    .executorService(executorService)
                    .defaultHandler(new ConfigHttpHandler(config))
                    .buildAndStart();
            LOG.info("FSImage exporter started and listening on http://{}:{}", address, httpServer.getPort());

            // Waits for parsed fsimage, so should run last after started HTTP server
            fsImageCollector = new FsImageCollector(config);
            registry.register(fsImageCollector);
        } catch (IOException | RuntimeException | Error e) {
            if (null == httpServer) {
                executorService.shutdown();
            }
            stop();
            throw e;
        }

        return this;
    }

    public int getPort() {
        return httpServer.getPort();
    }

    public void stop() {
        try {
            if (null != httpServer) {
                httpServer.close();
            }
        } finally {
            try {
                if (null != fsImageCollector) {
                    registry.unregister(fsImageCollector);
                    fsImageCollector.shutdown();
                }
            } finally {
                if (buildInfoRegistered) {
                    registry.unregister(buildInfo);
                    buildInfoRegistered = false;
                }
            }
        }
    }

    static Config loadConfig(InputStream inputStream) {
        Config config = new Yaml().loadAs(inputStream, Config.class);
        if (null == config) {
            throw new IllegalArgumentException("Configuration file is empty");
        }
        config.validate();
        return config;
    }

    static int parsePort(String portArg) {
        final int port;
        try {
            port = Integer.parseInt(portArg);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Invalid port number: " + portArg, e);
        }
        validatePort(port);
        return port;
    }

    private static void validatePort(int port) {
        if (port < 0 || port > 65535) {
            throw new IllegalArgumentException("Port out of range (0-65535): " + port);
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 3) {
            System.err.println("Usage: WebServer [-Dlog.level=[WARN|INFO|DEBUG]] <hostname> <port> <yml configuration file>"); // NOSONAR
            System.exit(1);
        }

        getRootLogger().setLevel(Level.toLevel(System.getProperty("log.level"), Level.INFO));

        int port = parsePort(args[1]);
        Config config;
        try (InputStream reader = Files.newInputStream(Path.of(args[2]))) {
            config = loadConfig(reader);
        }
        WebServer webServer = new WebServer().configure(config, args[0], port);
        Runtime.getRuntime().addShutdownHook(Thread.ofPlatform().name("fsimage-shutdown").unstarted(() -> {
            LOG.info("Shutting down FSImage exporter");
            webServer.stop();
        }));
    }
}
