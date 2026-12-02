FROM debian:bookworm-slim

RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc \
    libc6-dev \
    gcc-mingw-w64-i686 \
    gcc-mingw-w64-x86-64 \
    gcc-aarch64-linux-gnu \
    libc6-dev-arm64-cross \
    cmake \
    make \
    python3 \
    curl \
    bzip2 \
    ca-certificates \
    zip \
    && rm -rf /var/lib/apt/lists/*

# Download and build mbedTLS 3.6.2 static libraries for:
#   1. Windows x86 (i686-w64-mingw32)     -> /opt/mbedtls-win32
#   2. Windows x86_64 (x86_64-w64-mingw32)-> /opt/mbedtls-win64
#   3. Linux x86_64 (native gcc, -fPIC)   -> /opt/mbedtls-linux-x86_64
#   4. Linux arm64 (aarch64-linux-gnu, -fPIC) -> /opt/mbedtls-linux-arm64
ARG MBEDTLS_VER=3.6.2
RUN mkdir -p /opt/src && cd /opt/src && \
    curl -fsSL "https://github.com/Mbed-TLS/mbedtls/releases/download/mbedtls-${MBEDTLS_VER}/mbedtls-${MBEDTLS_VER}.tar.bz2" -o mbedtls.tar.bz2 && \
    tar -xjf mbedtls.tar.bz2 && \
    cd "mbedtls-${MBEDTLS_VER}" && \
    # 1. Windows x86 (i686)
    cmake -S . -B build-win32 \
      -DCMAKE_SYSTEM_NAME=Windows \
      -DCMAKE_C_COMPILER=/usr/bin/i686-w64-mingw32-gcc \
      -DCMAKE_AR=/usr/bin/i686-w64-mingw32-ar \
      -DCMAKE_RANLIB=/usr/bin/i686-w64-mingw32-ranlib \
      -DCMAKE_C_FLAGS="-O2" \
      -DCMAKE_INSTALL_PREFIX=/opt/mbedtls-win32 \
      -DENABLE_TESTING=OFF -DENABLE_PROGRAMS=OFF \
      -DUSE_STATIC_MBEDTLS_LIBRARY=ON -DUSE_SHARED_MBEDTLS_LIBRARY=OFF && \
    cmake --build build-win32 -j"$(nproc)" && cmake --install build-win32 && \
    # 2. Windows x86_64
    cmake -S . -B build-win64 \
      -DCMAKE_SYSTEM_NAME=Windows \
      -DCMAKE_C_COMPILER=/usr/bin/x86_64-w64-mingw32-gcc \
      -DCMAKE_AR=/usr/bin/x86_64-w64-mingw32-ar \
      -DCMAKE_RANLIB=/usr/bin/x86_64-w64-mingw32-ranlib \
      -DCMAKE_C_FLAGS="-O2" \
      -DCMAKE_INSTALL_PREFIX=/opt/mbedtls-win64 \
      -DENABLE_TESTING=OFF -DENABLE_PROGRAMS=OFF \
      -DUSE_STATIC_MBEDTLS_LIBRARY=ON -DUSE_SHARED_MBEDTLS_LIBRARY=OFF && \
    cmake --build build-win64 -j"$(nproc)" && cmake --install build-win64 && \
    # 3. Linux x86_64 (-fPIC for qagamex86_64.so + unit tests)
    cmake -S . -B build-linux-x86_64 \
      -DCMAKE_C_FLAGS="-O2 -fPIC" \
      -DCMAKE_POSITION_INDEPENDENT_CODE=ON \
      -DCMAKE_INSTALL_PREFIX=/opt/mbedtls-linux-x86_64 \
      -DENABLE_TESTING=OFF -DENABLE_PROGRAMS=OFF \
      -DUSE_STATIC_MBEDTLS_LIBRARY=ON -DUSE_SHARED_MBEDTLS_LIBRARY=OFF && \
    cmake --build build-linux-x86_64 -j"$(nproc)" && cmake --install build-linux-x86_64 && \
    # 4. Linux arm64 / aarch64 (-fPIC for qagameaarch64.so)
    cmake -S . -B build-linux-arm64 \
      -DCMAKE_SYSTEM_NAME=Linux \
      -DCMAKE_SYSTEM_PROCESSOR=aarch64 \
      -DCMAKE_C_COMPILER=/usr/bin/aarch64-linux-gnu-gcc \
      -DCMAKE_AR=/usr/bin/aarch64-linux-gnu-ar \
      -DCMAKE_RANLIB=/usr/bin/aarch64-linux-gnu-ranlib \
      -DCMAKE_C_FLAGS="-O2 -fPIC" \
      -DCMAKE_POSITION_INDEPENDENT_CODE=ON \
      -DCMAKE_INSTALL_PREFIX=/opt/mbedtls-linux-arm64 \
      -DENABLE_TESTING=OFF -DENABLE_PROGRAMS=OFF \
      -DUSE_STATIC_MBEDTLS_LIBRARY=ON -DUSE_SHARED_MBEDTLS_LIBRARY=OFF && \
    cmake --build build-linux-arm64 -j"$(nproc)" && cmake --install build-linux-arm64 && \
    rm -rf /opt/src

WORKDIR /work
