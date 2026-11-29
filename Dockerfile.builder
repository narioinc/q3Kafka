FROM debian:bookworm-slim

RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc \
    libc6-dev \
    gcc-mingw-w64-i686 \
    cmake \
    make \
    python3 \
    curl \
    ca-certificates \
    zip \
    && rm -rf /var/lib/apt/lists/*

# Download and build mbedTLS 3.6.2 static libraries for both Windows (i686-w64-mingw32) and Linux (x86_64)
ARG MBEDTLS_VER=3.6.2
RUN apt-get update && apt-get install -y --no-install-recommends bzip2 && rm -rf /var/lib/apt/lists/* && \
    mkdir -p /opt/src && cd /opt/src && \
    curl -fsSL "https://github.com/Mbed-TLS/mbedtls/releases/download/mbedtls-${MBEDTLS_VER}/mbedtls-${MBEDTLS_VER}.tar.bz2" -o mbedtls.tar.bz2 && \
    tar -xjf mbedtls.tar.bz2 && \
    cd "mbedtls-${MBEDTLS_VER}" && \
    # 1. Cross-compile static mbedTLS for Windows i686 (qagamex86.dll)
    cmake -S . -B build-win32 \
      -DCMAKE_SYSTEM_NAME=Windows \
      -DCMAKE_C_COMPILER=/usr/bin/i686-w64-mingw32-gcc \
      -DCMAKE_AR=/usr/bin/i686-w64-mingw32-ar \
      -DCMAKE_RANLIB=/usr/bin/i686-w64-mingw32-ranlib \
      -DCMAKE_C_FLAGS="-O2" \
      -DCMAKE_INSTALL_PREFIX=/opt/mbedtls-win32 \
      -DENABLE_TESTING=OFF \
      -DENABLE_PROGRAMS=OFF \
      -DUSE_STATIC_MBEDTLS_LIBRARY=ON \
      -DUSE_SHARED_MBEDTLS_LIBRARY=OFF && \
    cmake --build build-win32 -j"$(nproc)" && \
    cmake --install build-win32 && \
    # 2. Native static mbedTLS for Linux (unit tests)
    cmake -S . -B build-linux \
      -DCMAKE_C_FLAGS="-O2" \
      -DCMAKE_INSTALL_PREFIX=/opt/mbedtls-linux \
      -DENABLE_TESTING=OFF \
      -DENABLE_PROGRAMS=OFF \
      -DUSE_STATIC_MBEDTLS_LIBRARY=ON \
      -DUSE_SHARED_MBEDTLS_LIBRARY=OFF && \
    cmake --build build-linux -j"$(nproc)" && \
    cmake --install build-linux && \
    rm -rf /opt/src

WORKDIR /work
