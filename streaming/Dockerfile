# Flink plus the Kafka connector, which the official image doesn't include.
FROM flink:1.20.0-scala_2.12
ADD --chmod=644 https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.4.0-1.20/flink-sql-connector-kafka-3.4.0-1.20.jar /opt/flink/lib/
# Flink runs as its own user, so the file must be readable by everyone.
COPY --chmod=644 job.sql /opt/flink/job.sql
