FROM apache/airflow:2.8.1-python3.10

USER root

# Install OpenJDK-17 for PySpark and build essentials for psutil
RUN apt-get update && \
    apt-get install -y default-jre-headless procps gcc python3-dev && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

# Set JAVA_HOME
ENV JAVA_HOME=/usr/lib/jvm/default-java
ENV PATH=$JAVA_HOME/bin:$PATH

USER root

# Copy uv binary
COPY --from=ghcr.io/astral-sh/uv:latest /uv /bin/uv

# Install dependencies using uv with Airflow constraints
RUN /bin/uv pip install --system --no-cache \
    -c "https://raw.githubusercontent.com/apache/airflow/constraints-2.8.1/constraints-3.10.txt" \
    pyspark==3.5.0 \
    psycopg2-binary==2.9.9 \
    pandas==2.1.4 \
    apache-airflow-providers-postgres==5.10.0 \
    asyncpg

RUN mkdir -p /sources/logs /sources/dags /sources/plugins && chown -R airflow: /sources

USER airflow
