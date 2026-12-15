# syntax=docker/dockerfile:1
# Hadoop FSImage Exporter
#
# Ports:
# - 9709 : The port exposing exporter metrics
# Volumes:
# - /fsimage-location : The expected mount containing FSIMAGE files
#
# Example usage:
# > ./mvnw clean package
# > docker build -t example-fsimage-exporter -f Dockerfile .
# > docker run -it -p 9709:9709 -v $PWD/src/test/resources:/fsimage-location:ro example-fsimage-exporter
#
FROM azul-zulu:27.30-27.0.1.1-jre-headless-debian13

LABEL org.opencontainers.image.title="Hadoop HDFS FSImage Exporter" \
      org.opencontainers.image.description="Prometheus exporter for Hadoop HDFS FSImage snapshots" \
      org.opencontainers.image.url="https://github.com/marcelmay/hadoop-hdfs-fsimage-exporter" \
      org.opencontainers.image.source="https://github.com/marcelmay/hadoop-hdfs-fsimage-exporter" \
      org.opencontainers.image.licenses="Apache-2.0"

EXPOSE 9709
ARG APP_USER=fsimage_exporter
ARG APP_USER_ID=1000
ARG APP_HOME=/opt/fsimage-exporter
ARG JAR_FILE=target/fsimage-exporter-*.jar

ENV JAVA_OPTS="-XX:MaxRAMPercentage=75.0 -XX:+ExitOnOutOfMemoryError"
ENV FSIMAGE_EXPORTER_OPTS="0.0.0.0 9709 $APP_HOME/fsimage-exporter-config.yml"
ENV APP_HOME=$APP_HOME

# Update distribution packages and install dumb-init
RUN apt-get update \
    && DEBIAN_FRONTEND=noninteractive apt-get upgrade -y --no-install-recommends \
    && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends dumb-init \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# Create non-root user
RUN groupadd --gid "$APP_USER_ID" "$APP_USER" \
    && useradd --no-log-init --home-dir "$APP_HOME" --create-home \
               --uid "$APP_USER_ID" --gid "$APP_USER_ID" \
               --shell /usr/sbin/nologin "$APP_USER"

WORKDIR $APP_HOME
USER $APP_USER_ID:$APP_USER_ID

# Copy artifacts
COPY --chown=$APP_USER_ID:$APP_USER_ID ./fsimage-docker.yml $APP_HOME/fsimage-exporter-config.yml
COPY --chown=$APP_USER_ID:$APP_USER_ID ./$JAR_FILE $APP_HOME/fsimage-exporter.jar
COPY --chmod=0755 ./docker-entrypoint.sh /usr/local/bin/docker-entrypoint.sh

ARG APP_VERSION=""
ARG VCS_REF=""
LABEL org.opencontainers.image.version="$APP_VERSION" \
      org.opencontainers.image.revision="$VCS_REF"

# Run
ENTRYPOINT [ "/usr/bin/dumb-init", "--" ]
CMD [ "/usr/local/bin/docker-entrypoint.sh" ]
