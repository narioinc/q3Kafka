# Quake III Arena Kafka Telemetry Mod (`kafkaq3`)

A native Quake III Arena 1.32 server/game mod (`qagamex86.dll`) that publishes live in-game telemetry directly to Apache Kafka over **PLAINTEXT** or **SSL/TLS** (including CA verification and mTLS client certificates), configured from an external `kafka.conf` file with per-message-type topic routing and automatic default-topic fallbacks.

## Features

- **External Config File (`kafkaq3/kafka.conf`)**: Automatically loaded on map start from `g_kafkaConfigFile` (default `kafkaq3/kafka.conf`, or any external absolute path). Edit the file and run `kafka_reconnect` in the Quake 3 console to reload connectivity/topics live without restarting.
- **In-Process Native Kafka Producer with SSL/TLS**: Zero external runtime DLL dependencies (mbedTLS 3.6.2 is statically linked into `qagamex86.dll`; only standard Windows system DLLs `WS2_32.dll`, `bcrypt.dll`, `KERNEL32.dll`, `msvcrt.dll` are imported). Implements Kafka `ProduceRequest v3` + `RecordBatch v2` (CRC32-C), compatible with Kafka 0.11 through 4.x.
- **Non-Blocking Multi-Topic Background Thread**: All death and pickup events share a single persistent TCP/TLS connection and lock-protected ring buffer so gameplay never blocks on network I/O.
- **Per-Message-Type Topic Routing with Default Fallbacks**:
  - **Deaths** default to `topic.deaths` (`quake3-deaths`), with optional per-type overrides: `topic.deaths.player_kill`, `topic.deaths.player_death`, `topic.deaths.player_suicide`, `topic.deaths.bot_kill`, `topic.deaths.bot_suicide`, `topic.deaths.bot_world_death`.
  - **Item Pickups** default to `topic.pickups` (`quake3-pickups`), with optional per-type overrides: `topic.pickups.weapon`, `topic.pickups.ammo`, `topic.pickups.health`, `topic.pickups.armor`, `topic.pickups.powerup`, `topic.pickups.holdable`, `topic.pickups.team_flag`.
  - Any per-type topic left unset/empty automatically falls back to `topic.deaths` or `topic.pickups`.

## External Configuration (`kafkaq3/kafka.conf`)

Installed automatically to `<Quake 3 Arena>/kafkaq3/kafka.conf` from [mod/kafkaq3/kafka.conf](mod/kafkaq3/kafka.conf). You can also point to any external file via `+set g_kafkaConfigFile "<path>"` or `KAFKA_CONFIG="<path>" ./scripts/run_quake3_kafka.sh`.

```properties
enabled = 1
bootstrap.servers = 127.0.0.1:9092
security.protocol = PLAINTEXT

# SSL / TLS (when security.protocol = SSL)
ssl.ca.location =
ssl.certificate.location =
ssl.key.location =
ssl.key.password =
ssl.insecure = 0

client.id = quake3-kafka-mod
timeout.ms = 5000

deaths.enabled = 1
pickups.enabled = 1
player.only = 0
log.file = kafka_events.jsonl
debug = 1

# Default topics (used whenever a per-type topic below is omitted or empty)
topic.deaths = quake3-deaths
topic.pickups = quake3-pickups

# Optional per-death-type overrides
# topic.deaths.player_kill =
# topic.deaths.player_death =
# topic.deaths.player_suicide =
# topic.deaths.bot_kill =
# topic.deaths.bot_suicide =
# topic.deaths.bot_world_death =

# Optional per-pickup-type overrides
# topic.pickups.weapon =
# topic.pickups.ammo =
# topic.pickups.health =
# topic.pickups.armor =
# topic.pickups.powerup =
# topic.pickups.holdable =
# topic.pickups.team_flag =
```

**In-game console commands:**
- `kafka_status` — prints active config file, broker, protocol, default topics, delivery counts (`enqueued`/`sent`/`failed`/`dropped`), and last error.
- `kafka_reconnect` — reloads the external config file and reconnects the Kafka producer live.

## Event Payloads

- **Death events** (`event_category: "death"`): `event_type`, `player_involved`, `timestamp_utc`/`timestamp_ms`, `match_time_ms`, `map` (`name`, `title`), `game` (`gametype`, limits, `team_scores`), `weapon` (`mod_id`, `mod_name`, `name`, `is_splash`, `inflictor_classname`), `killer` & `victim` (clean/raw name, `client_num`, `is_bot`, `team`, `model`, `bot_skill`, `health`, `armor`, `active_weapon`/`held_weapon`, `score`, `deaths`, `awards`, 3D `position`, `velocity`, `airborne`, `powerups`), and `combat` (`damage`, `final_health`, `gibbed`, `is_self_kill`, `is_world_kill`, `is_team_kill`, `distance_units`, `was_excellent_multikill`, `was_gauntlet_humiliation`).
- **Pickup events** (`event_category: "pickup"`): `event_type`, `player_involved`, timing, `map`, `game`, `player` (name, `is_bot`, `team`, `model`, `health_before`/`health_after`, `armor_before`/`armor_after`, `ammo_before`/`ammo_after`, `active_weapon`, `score`, `deaths`, 3D `position`, `powerups`), and `item` (`category`, `classname`, `name`, `tag`, `quantity`, `was_dropped`, `already_owned`, `respawn_seconds`, 3D `position`).

## Quick Start

### 1. Start Local Kafka (`PLAINTEXT:9092` + `SSL:9094`)

```bash
./scripts/gen_kafka_certs.sh
docker compose up -d --wait
docker exec quake3-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic quake3-deaths --partitions 1 --replication-factor 1
docker exec quake3-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic quake3-pickups --partitions 1 --replication-factor 1
```

### 2. Build, Unit Test, & Install the Mod

```bash
make builder   # one-time: builds MinGW-w64 + static mbedTLS 3.6.2 builder image
make test      # runs PLAINTEXT & SSL/TLS multi-topic unit tests against Kafka
make install   # compiles qagamex86.dll and installs mod + kafka.conf to Quake 3 Arena/kafkaq3/
```

### 3. Watch Live Kafka Topics & Launch Quake 3 (Windowed)

```bash
# Watch deaths or pickups:
./scripts/consume_deaths.sh quake3-deaths
./scripts/consume_deaths.sh quake3-pickups

# Launch Quake III Arena in windowed mode using kafkaq3/kafka.conf:
./scripts/run_quake3_kafka.sh q3dm17

# Or point to a custom external config file:
KAFKA_CONFIG=kafkaq3/my-ssl.conf ./scripts/run_quake3_kafka.sh q3dm17
```
