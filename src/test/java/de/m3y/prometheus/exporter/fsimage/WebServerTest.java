package de.m3y.prometheus.exporter.fsimage;

import io.prometheus.metrics.model.registry.PrometheusRegistry;
import org.junit.Test;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.Set;

import static de.m3y.prometheus.assertj.PrometheusAssertions.assertThat;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

public class WebServerTest {

    @Test
    public void testStopBeforeConfigureIsSafe() {
        WebServer server = new WebServer(new PrometheusRegistry());
        server.stop();
    }

    @Test
    public void testConfigureClosesHttpServerOnFailure() {
        Config invalidConfig = new Config();
        invalidConfig.setFsImagePath("src/test/resources/does-not-exist");

        WebServer server = new WebServer(new PrometheusRegistry());
        assertThatExceptionOfType(IllegalArgumentException.class)
                .isThrownBy(() -> server.configure(invalidConfig, "localhost", 0))
                .withMessageContaining("does not exist");

        int boundPort = server.getPort();
        assertThatExceptionOfType(IOException.class)
                .isThrownBy(() -> new Socket("localhost", boundPort).close());
    }

    @Test
    public void testStopAndFailedConfigureUnregisterMetricsFromRegistry() throws IOException {
        PrometheusRegistry registry = new PrometheusRegistry();

        Config invalidConfig = new Config();
        invalidConfig.setFsImagePath("src/test/resources/does-not-exist");
        WebServer failedServer = new WebServer(registry);
        assertThatExceptionOfType(IllegalArgumentException.class)
                .isThrownBy(() -> failedServer.configure(invalidConfig, "localhost", 0));

        assertThat(registry.scrape())
                .doesNotContainMetric("fsimage_exporter_build")
                .doesNotContainMetric("fsimage_scrape_requests");

        Config validConfig = new Config();
        validConfig.setFsImagePath("src/test/resources");

        WebServer firstServer = new WebServer(registry);
        try {
            firstServer.configure(validConfig, "localhost", 0);
            assertThat(registry.scrape())
                    .containsMetric("fsimage_exporter_build")
                    .containsMetric("fsimage_scrape_requests");
        } finally {
            firstServer.stop();
        }

        assertThat(registry.scrape())
                .doesNotContainMetric("fsimage_exporter_build")
                .doesNotContainMetric("fsimage_scrape_requests");

        WebServer secondServer = new WebServer(registry);
        try {
            secondServer.configure(validConfig, "localhost", 0);
            assertThat(registry.scrape())
                    .containsMetric("fsimage_exporter_build")
                    .containsMetric("fsimage_scrape_requests");
        } finally {
            secondServer.stop();
        }
    }

    @Test
    public void testLoadConfigRejectsEmptyYaml() {
        ByteArrayInputStream empty = new ByteArrayInputStream(new byte[0]);
        assertThatExceptionOfType(IllegalArgumentException.class)
                .isThrownBy(() -> WebServer.loadConfig(empty))
                .withMessageContaining("empty");

        ByteArrayInputStream commentsOnly = new ByteArrayInputStream("# only a comment\n".getBytes(StandardCharsets.UTF_8));
        assertThatExceptionOfType(IllegalArgumentException.class)
                .isThrownBy(() -> WebServer.loadConfig(commentsOnly))
                .withMessageContaining("empty");
    }

    @Test
    public void testLoadConfigValidatesImmediately() {
        String invalidRegexYaml = "fsImagePath: 'src/test/resources'\npaths:\n  - '/datalake/[invalid'\n";
        ByteArrayInputStream invalidStream = new ByteArrayInputStream(invalidRegexYaml.getBytes(StandardCharsets.UTF_8));
        assertThatExceptionOfType(IllegalArgumentException.class)
                .isThrownBy(() -> WebServer.loadConfig(invalidStream))
                .withMessageContaining("Invalid regex");

        String validYaml = "fsImagePath: 'src/test/resources'\n";
        Config loaded = WebServer.loadConfig(new ByteArrayInputStream(validYaml.getBytes(StandardCharsets.UTF_8)));
        assertThat(loaded.getFsImagePath()).isEqualTo("src/test/resources");
    }

    @Test
    public void testParsePort() {
        assertThat(WebServer.parsePort("0")).isZero();
        assertThat(WebServer.parsePort("9709")).isEqualTo(9709);
        assertThat(WebServer.parsePort("65535")).isEqualTo(65535);

        assertThatExceptionOfType(IllegalArgumentException.class)
                .isThrownBy(() -> WebServer.parsePort("-1"))
                .withMessageContaining("0-65535");
        assertThatExceptionOfType(IllegalArgumentException.class)
                .isThrownBy(() -> WebServer.parsePort("65536"))
                .withMessageContaining("0-65535");
        assertThatExceptionOfType(IllegalArgumentException.class)
                .isThrownBy(() -> WebServer.parsePort("not-a-port"))
                .withMessageContaining("Invalid port");
    }

    @Test
    public void testConfigureValidatesArgumentsFailFast() {
        WebServer server = new WebServer(new PrometheusRegistry());
        assertThatExceptionOfType(IllegalArgumentException.class)
                .isThrownBy(() -> server.configure(null, "localhost", 0))
                .withMessageContaining("must not be null");

        Config validConfig = new Config();
        validConfig.setFsImagePath("src/test/resources");

        assertThatExceptionOfType(IllegalArgumentException.class)
                .isThrownBy(() -> server.configure(validConfig, " ", 0))
                .withMessageContaining("Bind address");

        assertThatExceptionOfType(IllegalArgumentException.class)
                .isThrownBy(() -> server.configure(validConfig, "localhost", -1))
                .withMessageContaining("0-65535");

        assertThatExceptionOfType(IllegalArgumentException.class)
                .isThrownBy(() -> server.configure(validConfig, "localhost", 70000))
                .withMessageContaining("0-65535");

        Config invalidRegexConfig = new Config();
        invalidRegexConfig.setFsImagePath("src/test/resources");
        invalidRegexConfig.setPaths(Set.of("/datalake/[unclosed"));
        assertThatExceptionOfType(IllegalArgumentException.class)
                .isThrownBy(() -> server.configure(invalidRegexConfig, "localhost", 0))
                .withMessageContaining("Invalid regex");
    }
}
