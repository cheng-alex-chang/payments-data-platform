#!/bin/sh
set -eu

# MinIO stopped distributing this image through Docker Hub. Keep using the same
# server release in Compose and Kubernetes by verifying its published binary.
release=RELEASE.2025-09-07T16-13-09Z
case "$(uname -m)" in
    x86_64)
        arch=amd64
        checksum=7c5bd8512c6e966455b1d198209358b2d191c77a83ab377c4073281065fb855f
        ;;
    aarch64)
        arch=arm64
        checksum=5c83cd2cf151717ba0243f73e1c7802ff36e272b67144bdd7f1f7d684fd6f03d
        ;;
    ppc64le)
        arch=ppc64le
        checksum=bf2b20db16d1b9e598ffcaa8c775908b558512346f81d359437125a1f1048d13
        ;;
    *)
        printf 'Unsupported MinIO architecture: %s\n' "$(uname -m)" >&2
        exit 1
        ;;
esac

destination=${1:?pass an install path for the MinIO binary}
download=$(mktemp "${destination}.XXXXXXXX")
trap 'rm -f "$download"' EXIT
url="https://github.com/minio/minio/releases/download/$release/minio.linux-$arch.$release"
curl --fail --silent --show-error --location --retry 3 --max-time 120 "$url" -o "$download"
printf '%s  %s\n' "$checksum" "$download" | sha256sum -c -
chmod 0755 "$download"
mv -f "$download" "$destination"
