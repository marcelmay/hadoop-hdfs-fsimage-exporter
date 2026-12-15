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
        try {
            HttpClient client = HttpClient.newHttpClient();
            HttpRequest request = HttpRequest.newBuilder(
                            URI.create("http://localhost:" + server.getAddress().getPort() + "/"))
                    .GET()
                    .build();
            HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());

            assertThat(response.statusCode()).isEqualTo(200);
            assertThat(response.headers().firstValue("Content-Type")).contains("text/html");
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
                    .contains("skipFileDistributionForPathSetStats : true");
        } finally {
            server.stop(0);
        }
    }
}
