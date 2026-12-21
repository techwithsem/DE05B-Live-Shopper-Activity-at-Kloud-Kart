# The freshness alert's image: the lab's Spark image plus kafka-python, so the alert can
# also measure the lag of a stream that reads the topic (ADR 06). The alert never runs Spark.
# Docker Compose builds it from docker-compose.override.yml, once the lab's Spark image is
# built (`docker compose build spark`, the lab's first step):
#   docker compose --profile alerts build freshness_alert
FROM kloudkart-spark:4.1.3

USER root
COPY requirements.txt /tmp/alert-requirements.txt
# --require-hashes: pip installs only the exact file whose hash is pinned in requirements.txt
RUN python3 -m pip install --no-cache-dir --require-hashes -r /tmp/alert-requirements.txt \
    && rm /tmp/alert-requirements.txt
USER spark
