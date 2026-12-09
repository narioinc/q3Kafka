---
sidebar_position: 3
title: Configuration
---

# Configuration

`q3kafka` loads its configuration automatically on map start from an **external `key = value` file** pointed to by the `g_kafkaConfigFile` CVar (default: `q3kafka/kafka.conf` relative to the `Quake 3 Arena/` directory, or any absolute path).

You can edit `kafka.conf` while the game is running and execute **`kafka_reconnect`** in the Quake 3 console (`~`) to reload settings live without restarting the map.

## Complete `kafka.conf` Reference

```properties
# Master enable toggle (1 = enabled, 0 = disabled)
enabled = 1

# Kafka broker connectivity
bootstrap.servers = 127.0.0.1:9092
security.protocol = PLAINTEXT        # PLAINTEXT or SSL

# SSL / TLS settings (used when security.protocol = SSL)
# Paths can be relative to Quake 3 Arena/ (e.g. q3kafka/ca.crt)
# or absolute (under Proton/Wine, Linux paths use Z:/path/to/file)
ssl.ca.location =
ssl.certificate.location =
ssl.key.location =
ssl.key.password =
ssl.insecure = 0                     # 1 skips cert verification (self-signed dev only)

client.id = quake3-kafka-mod
timeout.ms = 5000

# Stream toggles & filtering
deaths.enabled = 1
pickups.enabled = 1
player.only = 0                      # 0 = all players & bots, 1 = human-player events only
log.file = kafka_events.jsonl        # Optional local JSONL mirror inside q3kafka/ (empty disables)
debug = 1                            # Print concise event lines in the Quake 3 console

# Default topics (used whenever a per-type topic below is omitted or empty)
topic.deaths = quake3-deaths
topic.pickups = quake3-pickups

# Optional per-death-type overrides (fall back to topic.deaths)
# topic.deaths.player_kill =
# topic.deaths.player_death =
# topic.deaths.player_suicide =
# topic.deaths.bot_kill =
# topic.deaths.bot_suicide =
# topic.deaths.bot_world_death =

# Optional per-pickup-type overrides (fall back to topic.pickups)
# topic.pickups.weapon =
# topic.pickups.ammo =
# topic.pickups.health =
# topic.pickups.armor =
# topic.pickups.powerup =
# topic.pickups.holdable =
# topic.pickups.team_flag =

# Dynamic bot spawning (optional, disabled by default)
spawn.enabled = 0
spawn.topic = spawn
spawn.max_bots = 8
spawn.default_skill = 2
spawn.offset.reset = earliest
spawn.max_age_seconds = 1800
```

## Connectivity Examples

### PLAINTEXT (Default)

```properties
bootstrap.servers = 127.0.0.1:9092
security.protocol = PLAINTEXT
```

### SSL/TLS with Custom CA Verification

```properties
bootstrap.servers = kafka.example.com:9094
security.protocol = SSL
ssl.ca.location = q3kafka/ca.crt
ssl.insecure = 0
```

### Mutual TLS (mTLS)

```properties
bootstrap.servers = kafka.example.com:9094
security.protocol = SSL
ssl.ca.location = q3kafka/ca.crt
ssl.certificate.location = q3kafka/client.crt
ssl.key.location = q3kafka/client.key
ssl.key.password = optional-passphrase
```

### Self-Signed Dev Broker (Skip Verification)

```properties
bootstrap.servers = 127.0.0.1:9094
security.protocol = SSL
ssl.insecure = 1
```

## Per-Message-Type Topic Routing

Any message type can be routed to its own Kafka topic. If a per-type key is omitted or blank, `q3kafka` automatically falls back to `topic.deaths` (`quake3-deaths`) or `topic.pickups` (`quake3-pickups`):

| Category | Message Type | Config Key | Fallback Default |
|---|---|---|---|
| Death | Human killed bot/player | `topic.deaths.player_kill` | `topic.deaths` (`quake3-deaths`) |
| Death | Human killed by bot/player/world | `topic.deaths.player_death` | `topic.deaths` (`quake3-deaths`) |
| Death | Human suicide | `topic.deaths.player_suicide` | `topic.deaths` (`quake3-deaths`) |
| Death | Bot killed bot | `topic.deaths.bot_kill` | `topic.deaths` (`quake3-deaths`) |
| Death | Bot suicide | `topic.deaths.bot_suicide` | `topic.deaths` (`quake3-deaths`) |
| Death | Bot died to world/hazard | `topic.deaths.bot_world_death` | `topic.deaths` (`quake3-deaths`) |
| Pickup | Weapons | `topic.pickups.weapon` | `topic.pickups` (`quake3-pickups`) |
| Pickup | Ammo | `topic.pickups.ammo` | `topic.pickups` (`quake3-pickups`) |
| Pickup | Health | `topic.pickups.health` | `topic.pickups` (`quake3-pickups`) |
| Pickup | Armor | `topic.pickups.armor` | `topic.pickups` (`quake3-pickups`) |
| Pickup | Powerups | `topic.pickups.powerup` | `topic.pickups` (`quake3-pickups`) |
| Pickup | Holdables | `topic.pickups.holdable` | `topic.pickups` (`quake3-pickups`) |
| Pickup | CTF Flags | `topic.pickups.team_flag` | `topic.pickups` (`quake3-pickups`) |
| Match | Match started | `topic.matches.match_start` | `topic.matches` (`quake3-matches`) |
| Match | Match ended (final scoreboard) | `topic.matches.match_end` | `topic.matches` (`quake3-matches`) |
| Objective | Flag grabbed | `topic.objectives.flag_taken` | `topic.objectives` (`quake3-objectives`) |
| Objective | Flag captured | `topic.objectives.flag_captured` | `topic.objectives` (`quake3-objectives`) |
| Objective | Flag returned by player | `topic.objectives.flag_returned` | `topic.objectives` (`quake3-objectives`) |
| Objective | Dropped flag auto-returned | `topic.objectives.flag_auto_returned` | `topic.objectives` (`quake3-objectives`) |
| Session | Player/bot joined match | `topic.sessions.client_join` | `topic.sessions` (`quake3-sessions`) |
| Session | Player/bot disconnected | `topic.sessions.client_disconnect` | `topic.sessions` (`quake3-sessions`) |
| Session | In-game chat (`all`/`team`/`tell`) | `topic.sessions.client_chat` | `topic.sessions` (`quake3-sessions`) |
