package de.m3y.prometheus.exporter.fsimage;

import org.junit.Test;
import org.yaml.snakeyaml.Yaml;

import java.io.IOException;
import java.io.InputStreamReader;
import java.io.Reader;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

public class ConfigTest {
    @Test
    public void testReadYml() throws IOException {
        Config config;
        try (Reader reader = new InputStreamReader(
                Thread.currentThread().getContextClassLoader().getResourceAsStream("config.yml"))) {
            config = new Yaml().loadAs(reader, Config.class);
        }

        assertThat(config.getFsImagePath()).isEqualTo("src/test/resources");

        assertThat(config.isSkipFileDistributionForGroupStats()).isFalse();
        assertThat(config.isSkipFileDistributionForUserStats()).isFalse();

        // Paths
        assertThat(config.hasPaths()).isTrue();
        assertThat(config.getPaths()).containsExactlyInAnyOrder("/tmp", "/datalake/a.*", "/user/m.*");

        assertThat(config.isSkipFileDistributionForPathStats()).isTrue();

        // PathSets
        assertThat(config.hasPathSets()).isTrue();
        final Map<String, List<String>> pathSets = config.getPathSets();
        assertThat(pathSets).hasSize(2);
        assertThat(pathSets.get("userMmAndFooAndAsset1")).
                containsExactlyInAnyOrder("/datalake/asset3", "/user/mm", "/user/foo");
        assertThat(pathSets.get("datalakeAsset1and2"))
                .containsExactlyInAnyOrder("/datalak.?/asset[2]", "/datalake/asset1");
        assertThat(config.isSkipFileDistributionForPathSetStats()).isTrue();

        // File size distribution
        final List<String> buckets = config.getFileSizeDistributionBuckets();
        assertThat(buckets).isEqualTo(Arrays.asList("0", "42", "1MiB", "32MiB", "64MiB", "128MiB", "1GiB", "12GiB"));
        assertThat(config.getFileSizeDistributionBucketsAsDoubles()).isEqualTo(new double[]{
                0, 42, 1024 * 1024, 32 * 1024 * 1024, 64 * 1024 * 1024, 128 * 1024 * 1024,
                1024L * 1024L * 1024L, 12L * 1024L * 1024L * 1024L
        });
    }


    @Test
    public void testConfigDefaults() {
        final Config config = new Config();

        assertThat(config.getFileSizeDistributionBucketsAsDoubles()).isEqualTo(new double[]{
                0, 1024 * 1024, 32 * 1024 * 1024, 64 * 1024 * 1024, 128 * 1024 * 1024,
                1024L * 1024L * 1024L, 10L * 1024L * 1024L * 1024L
        });
        assertThat(config.getInitialLoadWaitTimeoutSeconds())
                .isEqualTo(Config.DEFAULT_INITIAL_LOAD_WAIT_TIMEOUT_SECONDS);
    }

    @Test
    public void testValidateValidConfig() {
        Config config = validConfig();
        config.setPaths(Set.of("/", "/tmp", "/datalake/a.*"));
        config.setPathSets(Map.of("teamA", List.of("/user/m.*", "/datalak.?/asset[2]")));
        config.validate();
    }

    @Test
    public void testValidateRejectsMissingFsImagePath() {
        Config config = new Config();
        assertThatExceptionOfType(IllegalArgumentException.class)
                .isThrownBy(config::validate)
                .withMessageContaining("fsImagePath");

        config.setFsImagePath("   ");
        assertThatExceptionOfType(IllegalArgumentException.class)
                .isThrownBy(config::validate)
                .withMessageContaining("fsImagePath");
    }

    @Test
    public void testValidateRejectsInvalidBuckets() {
        Config nullBuckets = validConfig();
        nullBuckets.setFileSizeDistributionBuckets(null);
        assertThatExceptionOfType(IllegalArgumentException.class)
                .isThrownBy(nullBuckets::validate)
                .withMessageContaining("fileSizeDistributionBuckets");

        Config emptyBuckets = validConfig();
        emptyBuckets.setFileSizeDistributionBuckets(Collections.emptyList());
        assertThatExceptionOfType(IllegalArgumentException.class)
                .isThrownBy(emptyBuckets::validate)
                .withMessageContaining("fileSizeDistributionBuckets");

        Config nullEntryBuckets = validConfig();
        nullEntryBuckets.setFileSizeDistributionBuckets(Arrays.asList("0", null, "1MiB"));
        assertThatExceptionOfType(IllegalArgumentException.class)
                .isThrownBy(nullEntryBuckets::validate)
                .withMessageContaining("null or blank");

        Config invalidSyntaxBuckets = validConfig();
        invalidSyntaxBuckets.setFileSizeDistributionBuckets(List.of("0", "not-a-size"));
        assertThatExceptionOfType(IllegalArgumentException.class)
                .isThrownBy(invalidSyntaxBuckets::validate)
                .withMessageContaining("not-a-size");

        Config negativeBuckets = validConfig();
        negativeBuckets.setFileSizeDistributionBuckets(List.of("-1", "1MiB"));
        assertThatExceptionOfType(IllegalArgumentException.class)
                .isThrownBy(negativeBuckets::validate)
                .withMessageContaining("-1");

        Config unsortedBuckets = validConfig();
        unsortedBuckets.setFileSizeDistributionBuckets(List.of("32MiB", "1MiB"));
        assertThatExceptionOfType(IllegalArgumentException.class)
                .isThrownBy(unsortedBuckets::validate)
                .withMessageContaining("strictly ascending");

        Config duplicateBuckets = validConfig();
        duplicateBuckets.setFileSizeDistributionBuckets(List.of("1MiB", "1MiB"));
        assertThatExceptionOfType(IllegalArgumentException.class)
                .isThrownBy(duplicateBuckets::validate)
                .withMessageContaining("strictly ascending");
    }

    @Test
    public void testValidateRejectsInvalidPaths() {
        Config nullPathEntry = validConfig();
        Set<String> withNull = new LinkedHashSet<>();
        withNull.add(null);
        nullPathEntry.setPaths(withNull);
        assertThatExceptionOfType(IllegalArgumentException.class)
                .isThrownBy(nullPathEntry::validate)
                .withMessageContaining("paths");

        Config relativePath = validConfig();
        relativePath.setPaths(Set.of("datalake/.*"));
        assertThatExceptionOfType(IllegalArgumentException.class)
                .isThrownBy(relativePath::validate)
                .withMessageContaining("must start with '/'");

        Config badRegexPath = validConfig();
        badRegexPath.setPaths(Set.of("/datalake/[unclosed"));
        assertThatExceptionOfType(IllegalArgumentException.class)
                .isThrownBy(badRegexPath::validate)
                .withMessageContaining("Invalid regex")
                .withMessageContaining("[unclosed");
    }

    @Test
    public void testValidateRejectsInvalidPathSets() {
        Config blankKey = validConfig();
        blankKey.setPathSets(Map.of("  ", List.of("/tmp")));
        assertThatExceptionOfType(IllegalArgumentException.class)
                .isThrownBy(blankKey::validate)
                .withMessageContaining("pathSets");

        Config nullList = validConfig();
        Map<String, List<String>> mapWithNull = new LinkedHashMap<>();
        mapWithNull.put("teamA", null);
        nullList.setPathSets(mapWithNull);
        assertThatExceptionOfType(IllegalArgumentException.class)
                .isThrownBy(nullList::validate)
                .withMessageContaining("teamA");

        Config emptyList = validConfig();
        emptyList.setPathSets(Map.of("teamA", Collections.emptyList()));
        assertThatExceptionOfType(IllegalArgumentException.class)
                .isThrownBy(emptyList::validate)
                .withMessageContaining("teamA");

        Config badRegexInSet = validConfig();
        badRegexInSet.setPathSets(Map.of("teamA", List.of("/datalake/(unclosed")));
        assertThatExceptionOfType(IllegalArgumentException.class)
                .isThrownBy(badRegexInSet::validate)
                .withMessageContaining("teamA")
                .withMessageContaining("Invalid regex");
    }

    @Test
    public void testValidateInitialLoadWaitTimeoutSeconds() {
        Config zeroTimeout = validConfig();
        zeroTimeout.setInitialLoadWaitTimeoutSeconds(0);
        zeroTimeout.validate();

        Config negativeTimeout = validConfig();
        negativeTimeout.setInitialLoadWaitTimeoutSeconds(-1);
        assertThatExceptionOfType(IllegalArgumentException.class)
                .isThrownBy(negativeTimeout::validate)
                .withMessageContaining("initialLoadWaitTimeoutSeconds");
    }

    private static Config validConfig() {
        Config config = new Config();
        config.setFsImagePath("src/test/resources");
        return config;
    }
}
