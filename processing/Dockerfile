FROM apache/spark:3.5.7-python3

USER root

# Kafka, Hudi and S3A (MinIO) connectors are baked into the image, so Spark
# jobs never download packages at runtime (works offline, starts faster).
ARG MAVEN_REPO=https://repo1.maven.org/maven2
RUN set -eux; \
    cd /opt/spark/jars; \
    for jar in \
      org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.7/spark-sql-kafka-0-10_2.12-3.5.7.jar \
      org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.7/spark-token-provider-kafka-0-10_2.12-3.5.7.jar \
      org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
      org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar \
      org/apache/hudi/hudi-spark3.5-bundle_2.12/1.0.2/hudi-spark3.5-bundle_2.12-1.0.2.jar \
      org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
      com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar \
    ; do \
      wget -q --tries=3 "${MAVEN_REPO}/${jar}"; \
    done; \
    chmod 644 /opt/spark/jars/*.jar

COPY processing/requirements.txt /tmp/processing-requirements.txt
RUN python3 -m pip install --no-cache-dir -r /tmp/processing-requirements.txt

COPY processing/spark_config/spark-defaults.conf /opt/spark/conf/spark-defaults.conf
RUN mkdir -p /opt/adia/output && chown -R 185:185 /opt/adia

USER 185:185
