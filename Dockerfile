FROM apache/spark:3.4.0-python3

USER root
WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    libsasl2-dev \
    build-essential \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN python3 -m pip install --no-cache-dir --upgrade pip && \
    python3 -m pip install --no-cache-dir -r requirements.txt && \
    python3 -m pip install --no-cache-dir "pytest>=7.4.0" "scikit-learn>=1.3.0"

COPY ./src ./src
COPY ./soda_checks ./soda_checks
COPY ./data ./data
COPY ./tests ./tests

ENV HOME="/tmp"
ENV PYTHONPATH="/app:/app/src:${PYTHONPATH}"

RUN mkdir -p /tmp/.soda && chown -R spark:spark /app /tmp/.soda
USER spark
