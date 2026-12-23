FROM ubuntu:24.04

ARG HADOOP_VERSION=3.4.3
ENV HADOOP_USER=hadoopminhchau \
    HADOOP_HOME=/opt/hadoop \
    JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64
ENV HADOOP_CONF_DIR=${HADOOP_HOME}/etc/hadoop \
    HADOOP_MAPRED_HOME=${HADOOP_HOME} \
    PATH=${HADOOP_HOME}/bin:${HADOOP_HOME}/sbin:${PATH}

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl openjdk-11-jdk-headless procps \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --create-home --shell /bin/bash "$HADOOP_USER"

# SHA-512 published by Apache for the Hadoop 3.4.3 x86_64 binary.
ARG HADOOP_SHA512=e25be7e57b4d3c5bfe83895844321a21d6cf7331266d524d8983c27cf484e576c3d79b3b60d590f8cddecf16229d0e232de2491b1b61b362ee7d67072c7290e1
RUN set -eux; \
    archive="hadoop-${HADOOP_VERSION}.tar.gz"; \
    release="hadoop-${HADOOP_VERSION}"; \
    cd /tmp; \
    for base in https://dlcdn.apache.org/hadoop/common https://archive.apache.org/dist/hadoop/common; do \
        if curl -fLsS --retry 2 --connect-timeout 15 --max-time 900 -o "$archive" "$base/$release/$archive"; then \
            break; \
        fi; \
        rm -f "$archive"; \
    done; \
    printf '%s  %s\n' "$HADOOP_SHA512" "$archive" | sha512sum --check -; \
    mkdir -p "$HADOOP_HOME"; \
    tar -xzf "$archive" -C "$HADOOP_HOME" --strip-components=1; \
    rm -f "$archive"; \
    chown -R "$HADOOP_USER:$HADOOP_USER" "$HADOOP_HOME"

COPY config/common/ config/cluster/ ${HADOOP_CONF_DIR}/
COPY --chmod=0755 entrypoint.sh test.sh /usr/local/bin/

ENTRYPOINT ["/usr/local/bin/entrypoint.sh"]
