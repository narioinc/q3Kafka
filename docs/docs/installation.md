---
sidebar_position: 2
title: Installation
---

# Installation

You can install **`q3kafka`** either by downloading a pre-built **release bundle** (recommended — no compiler required) or by building from source with Docker and `make`.

## Supported Engines & Architectures

Every commit to `main` automatically builds and publishes zero-dependency release bundles (with statically linked mbedTLS 3.6.2) via GitHub Actions:

| Release Bundle | Engine & Platform | Binary Included |
|---|---|---|
| **`q3kafka-universal.zip`** | **All Windows & Linux platforms below in one archive** | All 4 binaries |
| `q3kafka-win-x86.zip` | Vanilla Quake III Arena 1.32 (Windows & Linux Proton/Wine) & 32-bit `ioquake3` | `qagamex86.dll` |
| `q3kafka-win-x86_64.zip` | 64-bit Windows `ioquake3` | `qagamex86_64.dll` |
| `q3kafka-linux-x86_64.zip` | 64-bit Linux `ioquake3`, Steam Deck, Docker `ioq3ded` | `qagamex86_64.so` |
| `q3kafka-linux-arm64.zip` | ARM64 Linux `ioquake3` (Raspberry Pi 4/5, AWS Graviton / ARM servers) | `qagameaarch64.so` |

:::note macOS Users
Pre-built macOS bundles are not included in GitHub Releases. macOS Apple Silicon users can build `qagamearm64.dylib` locally in a few commands — see [Building on macOS (Apple Silicon)](#building-on-macos-apple-silicon) below.
:::

## Option 1: Install from Pre-Built Release Bundle (Recommended)

1. Download your platform zip (or **`q3kafka-universal.zip`**) from the [GitHub Releases](https://github.com/narioinc/q3Kafka/releases/latest) page.
2. *(Optional)* Verify the checksum:
   ```bash
   sha256sum -c q3kafka-universal.zip.sha256
   ```
3. Extract the zip directly into your existing **`Quake 3 Arena/`** or **`ioquake3/`** installation directory:
   - **Linux Steam (Vanilla Q3A)**: `/home/<user>/.steam/debian-installation/steamapps/common/Quake 3 Arena/`
   - **Linux `ioquake3` (user dir)**: `~/.q3a/` (or `/usr/lib/ioquake3/`)
   - **Windows Steam / `ioquake3`**: `C:\Program Files (x86)\Steam\steamapps\common\Quake 3 Arena\` (or your `ioquake3` install folder)
   - **macOS `ioquake3`**: `~/Library/Application Support/Quake3/`

   This creates a self-contained `q3kafka/` subfolder without modifying `baseq3/`:
   ```text
   Quake 3 Arena/  (or ioquake3/)
   ├── baseq3/
   └── q3kafka/
       ├── qagamex86.dll          # Vanilla Q3A 1.32 / Win32
       ├── qagamex86_64.dll       # Win64 ioquake3 (if universal or win-x86_64)
       ├── qagamex86_64.so        # Linux x86_64 ioquake3
       ├── qagameaarch64.so       # Linux ARM64 ioquake3
       ├── qagamearm64.dylib      # macOS Apple Silicon ioquake3
       ├── kafka.conf             # External Kafka connectivity & topic config
       ├── kafka.cfg              # Optional Quake 3 CVar config
       ├── description.txt        # Mod title in Mods menu
       └── README.md
   ```
4. Proceed to [Configuration](./configuration) to set your Kafka broker, security protocol, and topics.

---

## Option 2: Build from Source

### Prerequisites

- **Docker** (cross-compiles Windows `x86`/`x86_64` and Linux `x86_64`/`arm64` with static mbedTLS 3.6.2)
- **`make`** and **`git`**

### Steps

```bash
git clone https://github.com/narioinc/q3Kafka.git
cd q3Kafka

# 1. Build the multi-arch cross-compiler + mbedTLS 3.6.2 Docker image (one-time)
make builder

# 2. Build a specific target or all Docker targets:
make bundle-win-x86         # Vanilla Q3A 1.32 (qagamex86.dll)
make bundle-win-x86_64      # Windows 64-bit ioquake3 (qagamex86_64.dll)
make bundle-linux-x86_64    # Linux 64-bit ioquake3 (qagamex86_64.so)
make bundle-linux-arm64     # Linux ARM64 ioquake3 (qagameaarch64.so)
make bundle-all-docker      # All 4 above

# 3. Install vanilla x86 DLL into your Quake 3 Arena directory:
make install Q3_DIR="/path/to/Quake 3 Arena"
```

### Building on macOS (Apple Silicon)

```bash
brew install mbedtls
make macos-arm64 MBEDTLS_MACOS_PREFIX="$(brew --prefix mbedtls)"

# Copy into your macOS ioquake3 folder:
mkdir -p "$HOME/Library/Application Support/Quake3/q3kafka"
cp build/q3kafka/qagamearm64.dylib build/q3kafka/kafka.conf build/q3kafka/description.txt \
   "$HOME/Library/Application Support/Quake3/q3kafka/"
```

### Optional: Run Producer Unit Tests

With the local Kafka broker running (see [Running Quake 3](./running)), run:

```bash
make test
```

This runs synchronous and asynchronous multi-topic tests over both `PLAINTEXT` (`127.0.0.1:9092`) and CA-verified `SSL/TLS` (`127.0.0.1:9094`).
