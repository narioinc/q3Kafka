---
sidebar_position: 4
title: Running with Quake 3
---

# Running with an Existing Quake III Arena Install

:::important Required Engine Flags
Quake III Arena defaults to sandboxed QVM bytecode (`vm_game 2`). You **must** pass:
```text
+set fs_game q3kafka +set sv_pure 0 +set vm_game 0
```
so `quake3.exe` loads the native `q3kafka/qagamex86.dll` module.
:::

## 1. Start a Local Kafka Broker (Optional)

If you don't already have an Apache Kafka cluster, use the included `docker-compose.yml` to launch Apache Kafka 3.9.0 (KRaft) with both `PLAINTEXT` (`127.0.0.1:9092`) and `SSL` (`127.0.0.1:9094`) listeners:

```bash
./scripts/gen_kafka_certs.sh
cp certs/ca.crt "/path/to/Quake 3 Arena/q3kafka/ca.crt"   # needed only for SSL

docker compose up -d --wait

# Create default topics
docker exec quake3-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic quake3-deaths --partitions 1 --replication-factor 1
docker exec quake3-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic quake3-pickups --partitions 1 --replication-factor 1
docker exec quake3-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic spawn --partitions 1 --replication-factor 1
```

## 2. Launch Quake III Arena

### Linux (Steam Proton / Wine)

Use the helper script to launch Quake III Arena in windowed mode:

```bash
# Uses <Quake 3 Arena>/q3kafka/kafka.conf by default
./scripts/run_quake3_kafka.sh q3dm17

# Or point to a custom external config file
KAFKA_CONFIG="Z:/path/to/custom-kafka.conf" ./scripts/run_quake3_kafka.sh q3dm17
```

### Windows (Native `quake3.exe` or 64-bit `ioquake3.x86_64.exe`)

```batch
cd "C:\Program Files (x86)\Steam\steamapps\common\Quake 3 Arena"
quake3.exe +set fs_game q3kafka +set sv_pure 0 +set vm_game 0 +set sv_maxclients 16 +set r_fullscreen 0 +set g_kafkaConfigFile q3kafka/kafka.conf +map q3dm17 +addbot sarge 2 +addbot visor 2
```

### Linux Native `ioquake3` / `ioq3ded` (x86_64 & ARM64 / Raspberry Pi)

```bash
# Client (windowed):
ioquake3 +set fs_game q3kafka +set sv_pure 0 +set vm_game 0 +set sv_maxclients 16 +set r_fullscreen 0 +set g_kafkaConfigFile ~/.q3a/q3kafka/kafka.conf +map q3dm17

# Dedicated server (headless, e.g. Docker or ARM64 server):
ioq3ded +set fs_game q3kafka +set sv_pure 0 +set vm_game 0 +set sv_maxclients 16 +set g_kafkaConfigFile /path/to/q3kafka/kafka.conf +map q3dm17
```

### macOS Apple Silicon (`ioquake3` arm64)

```bash
/Applications/ioquake3/ioquake3.app/Contents/MacOS/ioquake3 \
  +set fs_game q3kafka +set sv_pure 0 +set vm_game 0 +set sv_maxclients 16 \
  +set r_fullscreen 0 +set g_kafkaConfigFile "$HOME/Library/Application Support/Quake3/q3kafka/kafka.conf" +map q3dm17
```

### Steam Launch Options

Right-click **Quake III Arena → Properties → Launch Options** and set:

```text
+set fs_game q3kafka +set sv_pure 0 +set vm_game 0 +set sv_maxclients 16 +set r_fullscreen 0 +set g_kafkaConfigFile q3kafka/kafka.conf
```

## 3. Consume Live Events

In a separate terminal:

```bash
# Stream death events
./scripts/consume_deaths.sh quake3-deaths

# Stream item pickup events
./scripts/consume_deaths.sh quake3-pickups
```

## 4. Verify In-Game

Open the Quake III Arena console (`~`) and run:

```text
kafka_status
```

You should see active broker, protocol, topics, and `sent > 0` with `failed=0`.
