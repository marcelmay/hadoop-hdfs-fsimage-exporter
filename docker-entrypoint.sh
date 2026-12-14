#!/bin/sh

set -efu

java_opts="${JAVA_OPTS:-}"
exporter_opts="${FSIMAGE_EXPORTER_OPTS:-}"

printf 'JAVA_OPTS=%s\n' "$java_opts"
printf 'FSIMAGE_EXPORTER_OPTS=%s\n' "$exporter_opts"
printf 'UID=%s\n' "$(id)"

# Build the Java argument vector without evaluating the environment values as
# shell commands. JAVA_OPTS and FSIMAGE_EXPORTER_OPTS remain word lists for
# backwards compatibility.
set -- $java_opts -jar "$APP_HOME/fsimage-exporter.jar" $exporter_opts

printf 'CMD=java'
for arg in "$@"; do
    printf ' %s' "$arg"
done
printf '\n'

exec java "$@"
