FROM ubuntu:24.04

ARG HADOOP_VERSION=3.4.3
ENV HADOOP_USER=hadoopdinhkhuong \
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

# Cài Python 3, thư viện Ingestion và Spark 3.5.10 + Delta Lake 3.3.0 trên cùng image
# để Master và 2 Slave có chung môi trường khi chạy PySpark trên YARN.
ARG SPARK_VERSION=3.5.10
ARG DELTA_VERSION=3.3.0
ENV SPARK_HOME=/opt/spark \
    PYSPARK_PYTHON=/usr/bin/python3 \
    PYSPARK_DRIVER_PYTHON=/usr/bin/python3
ENV PATH=${SPARK_HOME}/bin:${PATH}

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
       python3 python3-pip python3-setuptools python3-requests python3-lxml \
    && rm -rf /var/lib/apt/lists/* \
    && pip3 install --no-cache-dir --break-system-packages --no-deps "delta-spark==${DELTA_VERSION}"

RUN set -eux; \
    archive="spark-${SPARK_VERSION}-bin-hadoop3.tgz"; \
    cd /tmp; \
    for base in https://dlcdn.apache.org/spark https://archive.apache.org/dist/spark; do \
        if curl -fLsS --retry 2 --connect-timeout 15 --max-time 900 -o "$archive" "$base/spark-${SPARK_VERSION}/$archive"; then \
            break; \
        fi; \
        rm -f "$archive"; \
    done; \
    mkdir -p "$SPARK_HOME"; \
    tar -xzf "$archive" -C "$SPARK_HOME" --strip-components=1; \
    rm -f "$archive"; \
    curl -fLsS -o "${SPARK_HOME}/jars/delta-spark_2.12-${DELTA_VERSION}.jar" \
      "https://repo1.maven.org/maven2/io/delta/delta-spark_2.12/${DELTA_VERSION}/delta-spark_2.12-${DELTA_VERSION}.jar"; \
    curl -fLsS -o "${SPARK_HOME}/jars/delta-storage-${DELTA_VERSION}.jar" \
      "https://repo1.maven.org/maven2/io/delta/delta-storage/${DELTA_VERSION}/delta-storage-${DELTA_VERSION}.jar"; \
    chown -R "$HADOOP_USER:$HADOOP_USER" "$SPARK_HOME"

# Login shells start with a clean environment, including when using /usr/bin/login.
RUN printf '%s\n' \
      "export JAVA_HOME=$JAVA_HOME" \
      "export HADOOP_HOME=$HADOOP_HOME" \
      "export HADOOP_CONF_DIR=$HADOOP_CONF_DIR" \
      "export SPARK_HOME=$SPARK_HOME" \
      'export PATH="$PATH:$SPARK_HOME/bin:$HADOOP_HOME/bin:$HADOOP_HOME/sbin"' \
      > /etc/profile.d/hadoop.sh

ENTRYPOINT ["/usr/local/bin/entrypoint.sh"]
