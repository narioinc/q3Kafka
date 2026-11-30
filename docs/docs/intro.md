---
sidebar_position: 1
title: Introduction
---

# Introduction to `q3kafka`

**`q3kafka`** is a native Quake III Arena (Point Release 1.32) server/game mod (`qagamex86.dll`) that connects Quake III Arena directly to **Apache Kafka** for real-time bidirectional event streaming.

![q3kafka architecture](/img/q3kafka-hero.svg)

## Why `q3kafka`?

Quake III Arena's built-in `games.log` only emits minimal text lines and requires external log tailers to scrape basic frag or item lines. **`q3kafka`** hooks directly into the live game engine inside `qagamex86.dll` (`player_die()`, `Touch_Item()`, and `G_RunFrame()`) so every event has full internal engine context:

- **Deaths Stream (`quake3-deaths`)**: Every human player kill, human death, suicide, bot-on-bot kill, and environmental death (lava, void, falling, telefrag) with killer/victim stats, weapon/MOD, splash vs. direct hit, damage, gib status, airborne (airshot) flag, 3D coordinates, kill distance, awards, active powerups, and match time.
- **Item Pickups Stream (`quake3-pickups`)**: Every weapon, ammo, health, armor, powerup, holdable item, and CTF flag pickup with before/after health, armor, and ammo values.
- **Per-Message-Type Topic Routing**: Route any individual death type or pickup category to its own Kafka topic while automatically falling back to default topics when omitted.
- **Dynamic Bot Spawning (`spawn` topic)**: Optionally consume a Kafka topic to spawn named bots (up to 16 characters, explicit or random Quake 3 bot archetype), enforcing an 8-bot concurrency cap and skipping stale messages older than `spawn.max_age_seconds` (default 30 minutes).

## Architecture Highlights

- **Zero External Runtime DLLs**: Compiles into a single 32-bit Windows PE32 DLL (`qagamex86.dll`) importing only standard OS libraries (`WS2_32.dll`, `bcrypt.dll`, `KERNEL32.dll`, `msvcrt.dll`). **mbedTLS 3.6.2** is statically linked for SSL/TLS.
- **Native Kafka Wire Protocol**: Pure-C implementation of `ProduceRequest v3` (RecordBatch v2 + CRC32-C), `ListOffsetsRequest v1`, and `FetchRequest v4` — compatible with Apache Kafka `0.11` through `4.x` (as well as Redpanda and Confluent).
- **Non-Blocking Game Loop**: Outbound events are pushed into a lock-protected 512-slot ring buffer and transmitted by a background worker thread over a persistent TCP/TLS connection, so game frames never stutter.
