FROM python:3.12-slim

# We need git for pulls. We do NOT install docker here — we volume-mount the
# host's docker socket + binaries instead to keep the image tiny.
RUN apt-get update && apt-get install -y --no-install-recommends \
    git \
    openssh-client \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY deployer.py .

# Run as root so mounted docker socket is usable without sudo.
# If your deployment paths are owned by a non-root user, add a 'user:'
# directive in docker-compose.yml matching that UID.
USER root

RUN mkdir -p /config && touch /config/config.yaml && mkdir -p /data
RUN git config --global --add safe.directory '*'

EXPOSE 8080

ENTRYPOINT ["python", "-u", "deployer.py"]
CMD ["--config", "/config/config.yaml", "--data-dir", "/data"]
