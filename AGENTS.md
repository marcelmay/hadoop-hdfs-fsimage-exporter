# AGENTS.md

Guidance for coding agents working in `hadoop-hdfs-fsimage-exporter`.

## Project Overview

Prometheus exporter that parses Hadoop HDFS FSImage snapshots offline (via `de.m3y.hadoop.hdfs.hfsa:hfsa-lib`) and exposes filesystem statistics (total, per-user, per-group, per-path, and per-path-set) over HTTP.

## Tech Stack & Requirements

- **Language**: Java 21 (`release` 21 in `pom.xml`, enforced via `maven-enforcer-plugin`, compiled with `-Xlint:all`; CI runs on Zulu JDK 21 and 25).
- **Build**: Maven 3.9+ via wrapper `./mvnw` (enforced by `maven-enforcer-plugin`).
- **Core Libraries**: `hfsa-lib`, Prometheus Java Client 1.x (`prometheus-metrics-core`, `prometheus-metrics-exporter-httpserver`, `prometheus-metrics-instrumentation-jvm`), SnakeYAML, SLF4J + `slf4j-reload4j`.
- **Testing**: JUnit 4, AssertJ, `de.m3y.prometheus.assertj:assertj-prometheus`, JDK `HttpClient` (integration tests), JMH (`BenchmarkIT`).

## Build, Test, and Run Commands

- **Unit tests only** (Surefire, `**/*Test.java` — fast):
  ```bash
  ./mvnw test
  ```
- **Single unit test class**:
  ```bash
  ./mvnw test -Dtest=FsImageCollectorTest
  ```
- **Full build + integration tests** (Failsafe, `**/*IT.java` including `WebServerIT` and JMH `BenchmarkIT`; matches CI):
  ```bash
  ./mvnw --batch-mode -V --fail-at-end --errors install
  ```
- **Single integration test** (e.g., skip JMH benchmark):
  ```bash
  ./mvnw verify -Dit.test=WebServerIT -DfailIfNoTests=false
  ```
- **Run locally** (after `package`/`install` builds the shaded JAR in `target/fsimage-exporter-<version>.jar`):
  ```bash
  ./run_example.sh
  # or:
  java -jar target/fsimage-exporter-*.jar localhost 9709 example.yml
  ```
- **Docker build** (multi-arch `linux/amd64`, `linux/arm64` via `fabric8:docker-maven-plugin`):
  ```bash
  ./mvnw clean install -Pdocker
  ```

## Architecture

All production code is in `src/main/java/de/m3y/prometheus/exporter/fsimage/`:

- **`WebServer`**: Main entrypoint (`WebServer <hostname> <port> <yml>`). Configures Log4j root level (`-Dlog.level`), registers JVM `JvmMetrics` and `fsimage_exporter_build_info`, starts the Prometheus `HTTPServer` with a custom `/` handler, and registers `FsImageCollector`.
- **`Config`**: SnakeYAML configuration POJO (`fsImagePath`, `paths`, `pathSets`, `skipFileDistributionFor{Group,User,Path,PathSet}Stats`, and `fileSizeDistributionBuckets` parsed with `IECBinary`).
- **`ConfigHttpHandler`**: Serves the HTML status/configuration overview page at `/` with build info and a link to `/metrics`.
- **`FsImageCollector`**: Prometheus `MultiCollector` exposing scrape metrics (`fsimage_scrape_requests_total`, `fsimage_scrape_errors_total`, `fsimage_scrape_duration_seconds`) and delegating FSImage sample collection to `FsImageUpdateHandler`. Runs `FsImageWatcher` on a single-threaded `ScheduledExecutorService` with an immediate initial run and 60s fixed delay.
- **`FsImageWatcher`**: Polls `fsImagePath` for files matching `fsimage_\d+`, picks the lexicographically highest filename, and invokes the change callback when a new snapshot appears.
- **`FsImageUpdateHandler`**: Loads the FSImage in parallel using `FsImageLoader`, computes stats via `FsImageReporter`, stores the latest `Report` in an `AtomicReference`, and blocks scrapes via `ReentrantLock`/`Condition` only until the first report is computed. Tracks `fsimage_load_duration_seconds`, `fsimage_compute_stats_duration_seconds`, and `fsimage_load_file_size_bytes`.
- **`FsImageReporter`**: Traverses `FsImageData` via parallel `FsVisitor` to build overall, user, group, path (with per-segment regex expansion), and path-set stats (`fsize`, `csize`, `replication`, `blocks`, `dirs`, `links`). Switches `fsize` between Prometheus `Histogram` and `Summary` depending on the `skipFileDistributionFor*Stats` flags.
- **`BuildMetaInfo`**: Enum singleton whose getter return values are bytecode-injected during Maven's `process-classes` phase by `de.m3y.maven:inject-maven-plugin` using project version, build timestamp, and `buildnumber-maven-plugin` SCM metadata.

## Testing & Conventions

- **Test separation**: Unit tests end in `*Test.java` (Surefire); integration tests end in `*IT.java` (Failsafe).
- **Test fixtures**: `src/test/resources/fsimage_0001` is the sample FSImage used across unit and integration tests (its directory listing is documented in `WebServerIT.java`). Config fixtures are `config.yml` and `config-it.yml`.
- **Metric assertions**: Prefer `de.m3y.prometheus.assertj.PrometheusAssertions` when asserting `MetricSnapshots` / `MetricSnapshot` in unit tests.
- **Port binding in ITs**: `WebServerIT` and `BenchmarkIT` bind `localhost:9709`; ensure nothing else is listening on `9709` when running `verify`/`install`.
- **Compiler warnings**: `-Xlint:all` and deprecation warnings are enabled in `maven-compiler-plugin`; avoid introducing new compiler warnings.
- **Build-injected metadata**: `BuildMetaInfo` returns placeholder strings unless processed by Maven (`process-classes` phase).
- **Generated files**: `maven-shade-plugin` produces `dependency-reduced-pom.xml` at the repo root during `package`; avoid committing unintended changes to it unless explicitly desired.
- **Metric naming**: All exporter metrics use the `fsimage_` prefix and follow `fsimage_[<agg>_]<name>[_<type_suffix>]` (see `README.md` and `FsImageUpdateHandler` / `FsImageReporter` constants). Keep `README.md` and `ConfigHttpHandler` in sync when adding configuration options or metrics.
