package de.m3y.prometheus.exporter.fsimage;

import io.prometheus.client.CollectorRegistry;
import org.junit.After;
import org.junit.Test;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

public class WebServerTest {

    @After
    public void tearDown() {
        CollectorRegistry.defaultRegistry.clear();
    }

    @Test
    public void testStopBeforeConfigureIsSafe() {
        WebServer server = new WebServer();
        server.stop();
    }

    @Test
    public void testConfigureClosesHttpServerOnFailure() {
        Config invalidConfig = new Config();
        invalidConfig.setFsImagePath("src/test/resources/does-not-exist");

        WebServer server = new WebServer();
        assertThatExceptionOfType(IllegalArgumentException.class)
                .isThrownBy(() -> server.configure(invalidConfig, "localhost", 0))
                .withMessageContaining("does not exist");

        int boundPort = server.getPort();
        assertThatExceptionOfType(IOException.class)
                .isThrownBy(() -> new Socket("localhost", boundPort).close());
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
        WebServer server = new WebServer();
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
