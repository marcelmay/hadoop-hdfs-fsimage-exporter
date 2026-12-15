package de.m3y.prometheus.exporter.fsimage;

import io.prometheus.client.CollectorRegistry;
import org.junit.After;
import org.junit.Test;

import java.io.IOException;
import java.net.Socket;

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
}
