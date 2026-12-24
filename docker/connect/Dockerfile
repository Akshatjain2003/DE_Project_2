# Kafka Connect plus the Debezium Postgres connector, both pinned.
FROM apache/kafka:4.1.1
ARG DEBEZIUM_VERSION=3.8.0.Final
USER root
ADD https://repo1.maven.org/maven2/io/debezium/debezium-connector-postgres/${DEBEZIUM_VERSION}/debezium-connector-postgres-${DEBEZIUM_VERSION}-plugin.tar.gz /tmp/debezium.tar.gz
RUN mkdir -p /opt/connect-plugins \
 && tar -xzf /tmp/debezium.tar.gz -C /opt/connect-plugins \
 && rm /tmp/debezium.tar.gz
COPY connect-distributed.properties /opt/connect/connect-distributed.properties
USER appuser
EXPOSE 8083
CMD ["/opt/kafka/bin/connect-distributed.sh", "/opt/connect/connect-distributed.properties"]
