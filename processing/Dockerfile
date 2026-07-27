# Spark runtime for all batch + streaming jobs. Every Spark process in this project
# (the long-lived spark-iceberg service AND every Airflow-triggered ephemeral task
# container) is built from this exact image, so Spark never runs outside /processing.
FROM apache/spark:3.5.1-python3

USER root

ENV ICEBERG_VERSION=1.5.2 \
    HADOOP_AWS_VERSION=3.3.4 \
    AWS_SDK_VERSION=1.12.653

# The base image doesn't put spark-submit on PATH for docker exec / container
# commands (only its entrypoint's driver/executor modes find it), so every
# consumer -- README's docker exec, Airflow's DockerOperator tasks -- needs this.
ENV PATH="/opt/spark/bin:${PATH}"

RUN apt-get update \
    && apt-get install -y --no-install-recommends curl \
    && rm -rf /var/lib/apt/lists/* \
    && curl -fsSL -o /opt/spark/jars/iceberg-spark-runtime-3.5_2.12-${ICEBERG_VERSION}.jar \
        "https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/${ICEBERG_VERSION}/iceberg-spark-runtime-3.5_2.12-${ICEBERG_VERSION}.jar" \
    && curl -fsSL -o /opt/spark/jars/iceberg-aws-bundle-${ICEBERG_VERSION}.jar \
        "https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/${ICEBERG_VERSION}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar" \
    && curl -fsSL -o /opt/spark/jars/hadoop-aws-${HADOOP_AWS_VERSION}.jar \
        "https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/${HADOOP_AWS_VERSION}/hadoop-aws-${HADOOP_AWS_VERSION}.jar" \
    && curl -fsSL -o /opt/spark/jars/aws-java-sdk-bundle-${AWS_SDK_VERSION}.jar \
        "https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/${AWS_SDK_VERSION}/aws-java-sdk-bundle-${AWS_SDK_VERSION}.jar"

# Great Expectations (bonus data-quality layer, see
# processing/jobs/great_expectations_checks.py). Pinned to the last 0.18.x
# release for its simpler, Spark-DataFrame-friendly Validator API. `notebook`
# is pinned below 7 because GX's own unpinned "notebook" dependency otherwise
# resolves to a jupyterlab release that requires Python >=3.9 -- newer than
# this image's Python 3.8.
RUN pip install --no-cache-dir "great-expectations==0.18.19" "notebook<7"

# DataHub client (bonus data-lineage layer, see
# processing/jobs/datahub_lineage.py). 1.1.0.4 is the last acryl-datahub
# release supporting Python 3.8 (1.2.0+ requires 3.9+). The "datahub-rest"
# extra is just the REST emitter -- it skips the heavy source-connector
# dependencies (sqlalchemy, sql parsers, etc.) that the full package pulls in
# for ingesting from external systems, which this job never does.
RUN pip install --no-cache-dir "acryl-datahub[datahub-rest]==1.1.0.4"

COPY conf/spark-defaults.conf /opt/spark/conf/spark-defaults.conf
COPY jobs /opt/processing/jobs

WORKDIR /opt/processing

CMD ["tail", "-f", "/dev/null"]
