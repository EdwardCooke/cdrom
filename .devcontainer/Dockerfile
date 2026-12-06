FROM mcr.microsoft.com/devcontainers/go:1.27

RUN curl -1sLf 'https://dl.cloudsmith.io/public/gitguardian/ggshield/setup.deb.sh' | bash
RUN apt-get update && apt-get install -y \
    sqlite3 \
    curl \
    gnupg \
    lsb-release \
    ggshield \
    vim \
    protobuf-compiler

RUN curl -sL https://aka.ms/InstallAzureCLIDeb | bash

# Tilt: resolve the latest release at build time (override with
# --build-arg TILT_VERSION=vX.Y.Z to pin). The redirect from
# /releases/latest carries the tag; no GitHub API call (no rate limit).
ARG TILT_VERSION=latest
RUN case "$(dpkg --print-architecture)" in \
            amd64) arch=x86_64 ;; \
            arm64) arch=arm64 ;; \
            *) echo "Unsupported architecture for Tilt" >&2; exit 1 ;; \
        esac \
        && if [ "$TILT_VERSION" = "latest" ]; then \
            TILT_VERSION="$(curl -fsSLI -o /dev/null -w '%{url_effective}' https://github.com/tilt-dev/tilt/releases/latest | sed 's|.*/tag/||')"; \
        fi \
        && TILT_VERSION="${TILT_VERSION#v}" \
        && curl -fsSL "https://github.com/tilt-dev/tilt/releases/download/v${TILT_VERSION}/tilt.${TILT_VERSION}.linux.${arch}.tar.gz" -o /tmp/tilt.tar.gz \
        && tar -xzf /tmp/tilt.tar.gz -C /usr/local/bin tilt \
        && rm /tmp/tilt.tar.gz \
        && tilt version

# Set up the user
# The base image already has a 'vscode' user
