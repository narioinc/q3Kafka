---
sidebar_position: 6
title: Dynamic Bot Spawning
---

# Dynamic Bot Spawning (`spawn` Topic)

`q3kafka` includes an optional Kafka consumer that reads bot spawn requests from a Kafka topic (default: **`spawn`**) and dynamically spawns named bots into the active match.

## Configuration

Disabled by default. Enable in `q3kafka/kafka.conf` (and ensure `sv_maxclients` is at least `16` so up to 8 bots + players fit):

| `kafka.conf` Key | Matching CVar | Default | Description |
|---|---|---|---|
| `spawn.enabled` | `g_kafkaSpawnEnabled` | `0` | Enable (`1`) or disable (`0`) the spawn consumer |
| `spawn.topic` | `g_kafkaSpawnTopic` | `spawn` | Kafka topic to consume spawn messages from |
| `spawn.max_bots` | `g_kafkaSpawnMaxBots` | `8` | Max concurrently active Kafka-spawned bots (`1..8`) |
| `spawn.default_skill` | `g_kafkaSpawnDefaultSkill` | `2` | Default bot skill (`1..5`) when omitted in message |
| `spawn.offset.reset` | `g_kafkaSpawnOffsetReset` | `earliest` | Starting offset on map load (`earliest` or `latest`) |
| `spawn.max_age_seconds` | `g_kafkaSpawnMaxAgeSeconds` | `1800` | Max message age in seconds (`1800` = 30 min); older messages are skipped (`0` = disable) |

## Message Formats

### JSON Format

```json
{"name": "CyberSarge99", "bot_type": "sarge"}
{"name": "GhostRider"}
{"name": "ApexRail", "bot_type": "xaero", "skill": 4, "team": "red"}
```

### Plain-Text Format

Separators supported: space, comma (`,`), colon (`:`), or pipe (`|`):

```text
CyberSarge99 sarge
GhostRider
DeltaBot04,ranger
```

## Lifecycle & Rules

1. **16-Character Name Limit**: Names are sanitized and truncated to a maximum of **16 characters**.
2. **Optional Bot Type**: If `bot_type` is omitted (or unrecognized), `q3kafka` picks a random Quake III Arena bot character (`Sarge`, `Visor`, `Daemia`, `Klesk`, `Anarki`, `Xaero`, etc.).
3. **8-Bot Concurrency Cap**: At most `spawn.max_bots` (default & hard cap: **8**) Kafka-spawned bots can be active at once. When 8 are active, the consumer pauses (`paused=1`) and stops reading Kafka.
4. **Kill-Driven Refill**: When any Kafka-spawned bot is killed, its death event is published to `quake3-deaths`, the bot is removed from the match (instead of respawning), and the consumer automatically resumes to read and spawn the next queued message.
5. **Message Age Expiry (`spawn.max_age_seconds`)**:
   - Defaults to **`1800` seconds (30 minutes)**.
   - Each message's Kafka record timestamp (`CreateTime`) is compared against current UTC time when picked up.
   - **Example**: If `spawn.max_age_seconds = 600` (10 minutes) and a message arrived at `10:00 AM` but was only picked up at `10:15 AM` (age = 900s > 600s), the mod skips it, increments `skippedExpired` in `kafka_status`, and keeps advancing until it finds a message within the 10-minute window.
   - Set `spawn.max_age_seconds = 0` to disable age filtering.

## Quick Example

```bash
docker exec -i quake3-kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic spawn <<'EOF'
{"name":"AlphaBot01","bot_type":"sarge"}
{"name":"BravoBot02"}
DeltaBot04 ranger
EOF
```
