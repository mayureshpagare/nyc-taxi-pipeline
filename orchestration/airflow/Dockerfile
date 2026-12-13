ARG AIRFLOW_VERSION=3.1.3
FROM apache/airflow:${AIRFLOW_VERSION}-python3.12
ARG AIRFLOW_VERSION

COPY --from=eclipse-temurin:17-jre /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk
ENV PATH="${JAVA_HOME}/bin:${PATH}"


USER airflow
COPY requirements.txt /requirements.txt
COPY wheels/ /wheels/

RUN pip install --no-cache-dir --retries 10 --timeout 60 \
    --find-links /wheels \
    "apache-airflow==${AIRFLOW_VERSION}" -r /requirements.txt

RUN SPARK_HOME="$(python -c 'import os, pyspark; print(os.path.dirname(pyspark.__file__))')" \
    && chmod a+x "$SPARK_HOME"/bin/* "$SPARK_HOME"/sbin/*