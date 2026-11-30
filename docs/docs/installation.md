---
sidebar_position: 2
title: Installation
---

# Installation

You can install **`q3kafka`** either by downloading the pre-built **Windows x86 release bundle** (recommended — no compiler required) or by building from source with Docker and `make`.

## Option 1: Install from Pre-Built x86 Release Bundle (Recommended)

Every commit to `main` automatically builds and publishes a ready-to-use x86 bundle (`q3kafka-win-x86.zip`) via GitHub Actions.

1. Download **`q3kafka-win-x86.zip`** (and optionally `q3kafka-win-x86.zip.sha256`) from the [GitHub Releases](https://github.com/narioinc/q3Kafka/releases/latest) page.
2. *(Optional)* Verify the checksum:
   ```bash
   sha256sum -c q3kafka-win-x86.zip.sha256
   ```
3. Extract `q3kafka-win-x86.zip` directly into your existing **`Quake 3 Arena/`** installation directory:
   - **Linux (Steam)**: `/home/<user>/.steam/debian-installation/steamapps/common/Quake 3 Arena/`
   - **Windows (Steam)**: `C:\Program Files (x86)\Steam\steamapps\common\Quake 3 Arena\`

   This creates a self-contained `q3kafka/` subfolder without modifying `baseq3/`:
   ```text
   Quake 3 Arena/
   ├── quake3.exe
   ├── baseq3/
   └── q3kafka/
       ├── qagamex86.dll      # Native x86 PE32 mod with statically linked mbedTLS 3.6.2
       ├── kafka.conf         # External Kafka connectivity & topic configuration
       ├── kafka.cfg          # Optional Quake 3 CVar config
       ├── description.txt    # Mod title in Quake 3's Mods menu
       └── README.md
   ```
4. Proceed to [Configuration](./configuration) to set your Kafka broker, security protocol, and topics.

---

## Option 2: Build from Source

### Prerequisites

- **Docker** (used to cross-compile `qagamex86.dll` for `i686-w64-mingw32` with static mbedTLS 3.6.2)
- **`make`** and **`git`**

### Steps

```bash
git clone https://github.com/narioinc/q3Kafka.git
cd q3Kafka

# 1. Build the reproducible MinGW + mbedTLS 3.6.2 Docker image (one-time)
make builder

# 2. Compile build/q3kafka/qagamex86.dll and package build/dist/q3kafka-win-x86.zip
make bundle

# 3. Install directly into your existing Quake 3 Arena directory
make install Q3_DIR="/path/to/Quake 3 Arena"
```

### Optional: Run Producer Unit Tests

With the local Kafka broker running (see [Running Quake 3](./running)), run:

```bash
make test
```

This runs synchronous and asynchronous multi-topic tests over both `PLAINTEXT` (`127.0.0.1:9092`) and CA-verified `SSL/TLS` (`127.0.0.1:9094`).
