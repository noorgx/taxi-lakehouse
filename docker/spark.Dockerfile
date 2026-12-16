FROM python:3.12-slim-bookworm
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps curl \
    && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 PYTHONUNBUFFERED=1
# PySpark (456 MB, pure Python + jars) comes from a local cache of the same public 4.3.0 release when
# present; pip then sees it installed. Without docker/vendor, pip downloads it.
COPY docker/vendor/ /usr/local/lib/python3.12/site-packages/
COPY docker/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir --retries 10 --timeout 120 -r /tmp/requirements.txt
# Fetch Delta and the Kafka connector once, into the image's ivy cache.
COPY lakehouse/session.py /tmp/lakehouse/session.py
RUN cd /tmp && python -c "from lakehouse.session import spark; s = spark('warmup'); print(s.version); s.stop()"
WORKDIR /app
# LightGBM needs the OpenMP runtime.
RUN apt-get update && apt-get install -y --no-install-recommends libgomp1 && rm -rf /var/lib/apt/lists/*
