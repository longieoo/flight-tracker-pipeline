FROM python:3.11-slim

WORKDIR /dbt_project

USER root

RUN apt-get update && apt-get install -y --no-install-recommends \
    git \
 && rm -rf /var/lib/apt/lists/*

RUN pip install --no-cache-dir \
    dbt-core==1.10.13 \
    dbt-snowflake==1.10.2 \
    dbt-duckdb==1.9.6

RUN mkdir -p /root/.dbt
COPY profiles.yml /root/.dbt/profiles.yml
COPY . .

ENTRYPOINT ["dbt"]
