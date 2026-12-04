# Optional container for the compatibility bench.
#
#   docker build -t ubusio-compat compat
#   docker run --rm -v "$PWD":/src -w /src ubusio-compat compat/run.sh
#
# Foreign architectures run through qemu-user inside the container; no
# binfmt registration on the host is needed.
FROM debian:bookworm@sha256:1d04200c2ece1d4d75a2a6f8e11ebce7d86a2ae28b34bb2c9cbb3ee9f4953e75

RUN apt-get update && apt-get install -y --no-install-recommends \
        ca-certificates git cmake make gcc libc6-dev pkg-config libjson-c-dev \
        qemu-user curl \
    && rm -rf /var/lib/apt/lists/*

ARG GO_VERSION=1.23.12
RUN arch=$(dpkg --print-architecture) \
    && curl -fsSL "https://go.dev/dl/go${GO_VERSION}.linux-${arch}.tar.gz" | tar -C /usr/local -xz
ENV PATH=/usr/local/go/bin:$PATH \
    GOFLAGS=-buildvcs=false
