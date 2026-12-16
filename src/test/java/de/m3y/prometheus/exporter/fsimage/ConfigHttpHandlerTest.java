package de.m3y.prometheus.exporter.fsimage;

import com.sun.net.httpserver.HttpServer;
import org.junit.Test;

import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

public class ConfigHttpHandlerTest {

    @Test
    public void testHandleRendersConfigAndBuildInfo() throws Exception {
        Config config = new Config();
        config.setFsImagePath("/var/hdfs/fsimage");
        config.setPaths(Set.of("/datalake/a.*"));
        config.setPathSets(Map.of("teamA", List.of("/user/alice", "/user/bob")));
        config.setSkipFileDistributionForGroupStats(true);
        config.setSkipFileDistributionForUserStats(false);
        config.setSkipFileDistributionForPathStats(true);
        config.setSkipFileDistributionForPathSetStats(true);

        HttpServer server = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
        server.createContext("/", new ConfigHttpHandler(config));
        server.start();
        try (HttpClient client = HttpClient.newHttpClient()) {
            HttpRequest request = HttpRequest.newBuilder(
                            URI.create("http://localhost:" + server.getAddress().getPort() + "/"))
                    .GET()
                    .build();
            HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());

            assertThat(response.statusCode()).isEqualTo(200);
            assertThat(response.headers().firstValue("Content-Type")).contains("text/html; charset=utf-8");
            assertThat(response.body())
                    .contains("Hadoop HDFS FSImage Exporter")
                    .contains("/metrics")
                    .contains("/var/hdfs/fsimage")
                    .contains("/datalake/a.*")
                    .contains("teamA")
                    .contains("/user/alice")
                    .contains("/user/bob")
                    .contains("skipFileDistributionForGroupStats : true")
                    .contains("skipFileDistributionForUserStats : false")
                    .contains("skipFileDistributionForPathStats : true")
                    .contains("skipFileDistributionForPathSetStats : true")
                    .contains("initialLoadWaitTimeoutSeconds : " + Config.DEFAULT_INITIAL_LOAD_WAIT_TIMEOUT_SECONDS);
        } finally {
            server.stop(0);
        }
    }

    @Test
    public void testHandleEscapesHtmlAndReturns404ForUnknownPaths() throws Exception {
        Config config = new Config();
        config.setFsImagePath("/var/hdfs/<img src=x>&\"'test");
        config.setPaths(Set.of("/datalake/(?<name>[^/]+)&x"));
        config.setPathSets(Map.of("team<A>&\"B'", List.of("/user/<script>alert(1)</script>")));
        config.setFileSizeDistributionBuckets(List.of("0", "<1 MiB>"));

        HttpServer server = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
        server.createContext("/", new ConfigHttpHandler(config));
        server.start();
        try (HttpClient client = HttpClient.newHttpClient()) {
            String baseUrl = "http://localhost:" + server.getAddress().getPort();

            HttpResponse<String> rootResponse = client.send(
                    HttpRequest.newBuilder(URI.create(baseUrl + "/")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(rootResponse.statusCode()).isEqualTo(200);
            assertThat(rootResponse.headers().firstValue("Content-Type")).contains("text/html; charset=utf-8");
            assertThat(rootResponse.body())
                    .contains("/var/hdfs/&lt;img src=x&gt;&amp;&quot;&#39;test")
                    .contains("/datalake/(?&lt;name&gt;[^/]+)&amp;x")
                    .contains("team&lt;A&gt;&amp;&quot;B&#39;")
                    .contains("/user/&lt;script&gt;alert(1)&lt;/script&gt;")
                    .contains("[0, &lt;1 MiB&gt;]")
                    .doesNotContain("<script>")
                    .doesNotContain("<img src=x>");

            HttpResponse<String> faviconResponse = client.send(
                    HttpRequest.newBuilder(URI.create(baseUrl + "/favicon.ico")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(faviconResponse.statusCode()).isEqualTo(404);
            assertThat(faviconResponse.body()).isEmpty();
        } finally {
            server.stop(0);
        }
    }

    @Test
    public void testEscapeHtml() {
        assertThat(ConfigHttpHandler.escapeHtml(null)).isEmpty();
        assertThat(ConfigHttpHandler.escapeHtml("plain text")).isEqualTo("plain text");
        assertThat(ConfigHttpHandler.escapeHtml("<a href=\"x\" & 'y'>"))
                .isEqualTo("&lt;a href=&quot;x&quot; &amp; &#39;y&#39;&gt;");
    }
}
