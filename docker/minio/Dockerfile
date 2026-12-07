# Official upstream source release; prebuilt community images are no longer available.
ARG MINIO_RELEASE_TAG=RELEASE.2025-10-15T17-29-55Z
ARG MINIO_VERSION=2025-10-15T17:29:55Z
ARG MINIO_COMMIT=9e49d5e7a648f00e26f2246f4dc28e6b07f8c84a

FROM golang:1.24.8-bookworm AS build
ARG MINIO_RELEASE_TAG
ARG MINIO_VERSION
ARG MINIO_COMMIT
ENV CGO_ENABLED=0
RUN git clone --depth 1 --branch "${MINIO_RELEASE_TAG}" \
      https://github.com/minio/minio.git /src/minio \
    && test "$(git -C /src/minio rev-parse HEAD)" = "${MINIO_COMMIT}" \
    && cd /src/minio \
    && LDFLAGS="$(MINIO_RELEASE=RELEASE go run buildscripts/gen-ldflags.go "${MINIO_VERSION}")" \
    && go build -tags kqueue -trimpath --ldflags "${LDFLAGS}" -o /go/bin/minio . \
    && /go/bin/minio --version | tee /minio-build-info.txt \
    && grep -F "${MINIO_RELEASE_TAG}" /minio-build-info.txt \
    && grep -F "${MINIO_COMMIT}" /minio-build-info.txt

FROM debian:bookworm-slim
ARG MINIO_RELEASE_TAG
ARG MINIO_COMMIT
LABEL org.opencontainers.image.source="https://github.com/minio/minio" \
      org.opencontainers.image.version="${MINIO_RELEASE_TAG}" \
      org.opencontainers.image.revision="${MINIO_COMMIT}"
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl \
    && rm -rf /var/lib/apt/lists/*
COPY --from=build /go/bin/minio /usr/local/bin/minio
COPY --from=build /minio-build-info.txt /usr/local/share/minio-build-info.txt
EXPOSE 9000 9001
ENTRYPOINT ["minio"]
CMD ["server", "/data", "--console-address", ":9001"]
