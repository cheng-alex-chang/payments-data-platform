FROM curlimages/curl:8.20.0

USER root
COPY install.sh /tmp/install-minio.sh
RUN sh /tmp/install-minio.sh /usr/local/bin/minio

ENTRYPOINT ["/usr/local/bin/minio"]
