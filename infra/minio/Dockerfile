# syntax=docker/dockerfile:1.7
# MinIO community edition no longer ships container images (Docker Hub repo removed, late 2025).
# We build the pinned upstream release from source (AGPLv3) — see docs/adr/0006-minio-from-source.md.
ARG GO_IMAGE=golang:1.24.2-bookworm
ARG RUNTIME_IMAGE=gcr.io/distroless/static-debian12:nonroot
ARG MC_RUNTIME_IMAGE=debian:12.10-slim

FROM ${GO_IMAGE} AS build
ARG MINIO_TAG=RELEASE.2025-04-22T22-12-26Z
ARG MC_TAG=RELEASE.2025-04-16T18-13-26Z
RUN --mount=type=secret,id=extra_ca,required=false \
    if [ -s /run/secrets/extra_ca ]; then cp /run/secrets/extra_ca /usr/local/share/ca-certificates/extra.crt && update-ca-certificates >/dev/null; fi
ENV CGO_ENABLED=0 GOFLAGS=-trimpath
RUN git clone --depth 1 --branch "$MINIO_TAG" https://github.com/minio/minio /src/minio \
 && cd /src/minio && go build -ldflags "-s -w -X github.com/minio/minio/cmd.Version=${MINIO_TAG#RELEASE.}" -o /out/minio . \
 && git clone --depth 1 --branch "$MC_TAG" https://github.com/minio/mc /src/mc \
 && cd /src/mc && go build -ldflags "-s -w" -o /out/mc . \
 && rm -rf /src /root/go/pkg /root/.cache && mkdir -p /out/data

# --- mc client (init job needs a shell)
FROM ${MC_RUNTIME_IMAGE} AS mc
COPY --from=build /out/mc /usr/local/bin/mc
RUN useradd -u 1000 -M -s /usr/sbin/nologin mc
USER 1000
ENTRYPOINT ["mc"]

# --- MinIO server: distroless, no shell, non-root (65532), CA certs included. Default target.
FROM ${RUNTIME_IMAGE} AS server
LABEL org.opencontainers.image.title="agrosense-minio" org.opencontainers.image.licenses="AGPL-3.0"
COPY --from=build /out/minio /out/mc /usr/local/bin/
COPY --from=build --chown=65532:65532 /out/data /data
USER 65532
EXPOSE 9000 9001
ENTRYPOINT ["minio"]
CMD ["server", "/data", "--console-address", ":9001"]
