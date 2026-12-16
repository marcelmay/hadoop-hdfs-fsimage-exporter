package de.m3y.prometheus.exporter.fsimage;

import com.sun.net.httpserver.HttpExchange;

import java.io.IOException;
import java.net.HttpURLConnection;
import java.nio.charset.StandardCharsets;
import java.util.Collection;
import java.util.List;
import java.util.Map;

/**
 * Displays a welcome page containing build info and link to metrics.
 */
public class ConfigHttpHandler implements com.sun.net.httpserver.HttpHandler {

    private final byte[] content;

    public ConfigHttpHandler(Config config) {
        this.content = buildContent(config).getBytes(StandardCharsets.UTF_8);
    }

    @Override
    public void handle(HttpExchange httpExchange) throws IOException {
        try {
            if (!"/".equals(httpExchange.getRequestURI().getPath())) {
                httpExchange.sendResponseHeaders(HttpURLConnection.HTTP_NOT_FOUND, -1);
                return;
            }
            httpExchange.getResponseHeaders().set("Content-Type", "text/html; charset=utf-8");
            httpExchange.sendResponseHeaders(HttpURLConnection.HTTP_OK, content.length);
            httpExchange.getResponseBody().write(content);
        } finally {
            httpExchange.close();
        }
    }

    private static String buildContent(Config config) {
        StringBuilder buf = new StringBuilder().append("""
                <html>
                <head><title>Hadoop HDFS FSImage Exporter</title></head>
                <body>
                <h1>Hadoop HDFS FSImage Exporter</h1>
                <p><a href="/metrics">Metrics</a></p>
                <h2>Build info</h2>\
                <ul>\
                <li>App version:\s""").append(escapeHtml(BuildMetaInfo.INSTANCE.getVersion())).append("</li>"
                + "<li>Build time : ").append(escapeHtml(BuildMetaInfo.INSTANCE.getBuildTimeStamp())).append("</li>"
                + "<li>SCM branch : ").append(escapeHtml(BuildMetaInfo.INSTANCE.getBuildScmBranch())).append("</li>"
                + "<li>SCM version : ").append(escapeHtml(BuildMetaInfo.INSTANCE.getBuildScmVersion())).append("</li>"
                + "</ul>"
                + "<h2>Configuration</h2><ul>"
                + "<li>Path to HDFS NameNode fsImage snapshots : ").append(escapeHtml(config.getFsImagePath())).append("</li>");
        buf.append("<li>skipFileDistributionForGroupStats : ").append(config.isSkipFileDistributionForGroupStats()).append("</li>");
        buf.append("<li>skipFileDistributionForUserStats : ").append(config.isSkipFileDistributionForUserStats()).append("</li>");
        buf.append("<li>fileSizeDistributionBuckets : ").append(escapeHtml(String.valueOf(config.getFileSizeDistributionBuckets()))).append("</li>");

        if (config.hasPaths()) {
            buf.append("<li>Paths : <ul>");
            appendAsListItems(buf, config.getPaths());
            buf.append("</ul></li>");
        }
        buf.append("<li>skipFileDistributionForPathStats : ").append(config.isSkipFileDistributionForPathStats()).append("</li>");

        if (config.hasPathSets()) {
            buf.append("<li>Path sets : <ul>");
            for (Map.Entry<String, List<String>> entry : config.getPathSets().entrySet()) {
                buf.append("<li>").append(escapeHtml(entry.getKey())).append("<ul>");
                appendAsListItems(buf, entry.getValue());
                buf.append("</ul></li>");
            }
            buf.append("</ul></li>");
        }
        buf.append("<li>skipFileDistributionForPathSetStats : ").append(config.isSkipFileDistributionForPathSetStats()).append("</li>");
        buf.append("<li>initialLoadWaitTimeoutSeconds : ").append(config.getInitialLoadWaitTimeoutSeconds()).append("</li>");
        buf.append(
                "</ul></body>\n"
                        + "</html>");
        return buf.toString();
    }

    private static void appendAsListItems(StringBuilder buf, Collection<String> items) {
        if (null == items) {
            return;
        }
        for (String path : items) {
            buf.append("<li>").append(escapeHtml(path)).append("</li>");
        }
    }

    static String escapeHtml(String value) {
        if (null == value) {
            return "";
        }
        StringBuilder escaped = new StringBuilder(value.length());
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            switch (c) {
                case '&' -> escaped.append("&amp;");
                case '<' -> escaped.append("&lt;");
                case '>' -> escaped.append("&gt;");
                case '"' -> escaped.append("&quot;");
                case '\'' -> escaped.append("&#39;");
                default -> escaped.append(c);
            }
        }
        return escaped.toString();
    }
}
