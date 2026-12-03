FROM eclipse-temurin:21-jre AS jre
FROM apache/airflow:3.4.0-python3.12
USER root
COPY --from=jre /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk
ENV PATH="/opt/java/openjdk/bin:${PATH}"
COPY requirements.txt /tmp/flight-requirements.txt
RUN python -m venv /opt/flight-venv && /opt/flight-venv/bin/pip install --no-cache-dir -r /tmp/flight-requirements.txt
USER airflow
