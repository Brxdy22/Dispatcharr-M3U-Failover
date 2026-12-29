FROM python:3.12-alpine
LABEL org.opencontainers.image.title=m3u-failover \
      org.opencontainers.image.version=1.6.0.1 \
      org.opencontainers.image.authors=Brxdy22 \
      org.opencontainers.image.licenses=MIT \
      org.opencontainers.image.source=https://github.com/Brxdy22/Dispatcharr-M3U-Failover
WORKDIR /app
COPY failover.py /app/failover.py
ENV PYTHONUNBUFFERED=1
USER 1000:1000
ENTRYPOINT ["python", "/app/failover.py"]
