FROM apache/airflow:3.4.0

USER root
# Debian Trixie (image Airflow 3.4) : OpenJDK 21 (Spark 3.5 compatible)
# procps → ps (Spark) ; curl → jars Delta (évite Ivy / truststore Java cassé)
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        openjdk-21-jre-headless \
        ca-certificates \
        procps \
        curl \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/* \
    && JVM_DIR="$(ls -d /usr/lib/jvm/java-21-openjdk-* | head -n1)" \
    && ln -sfn "$JVM_DIR" /usr/lib/jvm/java-21
ENV JAVA_HOME=/usr/lib/jvm/java-21

# Jars Delta Lake 3.2.1 (Scala 2.12) — alignés avec delta-spark==3.2.1 / Spark 3.5
RUN mkdir -p /opt/delta-jars \
    && curl -fsSL -o /opt/delta-jars/delta-spark_2.12-3.2.1.jar \
      https://repo1.maven.org/maven2/io/delta/delta-spark_2.12/3.2.1/delta-spark_2.12-3.2.1.jar \
    && curl -fsSL -o /opt/delta-jars/delta-storage-3.2.1.jar \
      https://repo1.maven.org/maven2/io/delta/delta-storage/3.2.1/delta-storage-3.2.1.jar \
    && chown -R airflow:root /opt/delta-jars
ENV DELTA_JARS=/opt/delta-jars/delta-spark_2.12-3.2.1.jar,/opt/delta-jars/delta-storage-3.2.1.jar

USER airflow
COPY airflow/requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt

COPY airflow/dags/ /opt/airflow/dags/
COPY airflow/plugins/ /opt/airflow/plugins/
COPY airflow/entrypoint.sh /entrypoint.sh

RUN mkdir -p /opt/airflow/datalake \
    && echo '{"admin":"admin"}' > /opt/airflow/simple_auth_manager_passwords.json.generated

# dumb-init = entrypoint officiel Airflow (signaux / PID 1)
ENTRYPOINT ["/usr/bin/dumb-init", "--", "/bin/bash", "/entrypoint.sh"]
