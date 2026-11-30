---
sidebar_position: 7
title: Troubleshooting
---

# Troubleshooting

## Inspect Live Status (`kafka_status`)

Open the Quake III Arena console (`~`) during a match and run:

```text
kafka_status
```

Example healthy output:

```text
[KafkaMod] config=q3kafka/kafka.conf broker=127.0.0.1:9094 protocol=SSL deathsTopic=quake3-deaths(1) pickupsTopic=quake3-pickups(1) playerOnly=0 enqueued=44 sent=44 failed=0 dropped=0
[KafkaMod] spawn=ON topic=spawn active=8/8 totalSpawned=10 skippedExpired=2 maxAgeSec=600 fetched=12 nextOffset=12 paused=1 errors=0
```

## Common Issues

### Mod is not loading (`gamename` still shows `baseq3`)
- Verify you launched with `+set fs_game q3kafka +set sv_pure 0 +set vm_game 0`.
- Verify `<Quake 3 Arena>/q3kafka/qagamex86.dll` exists.

### `TCP connect failed to ...`
- Verify `bootstrap.servers` in `q3kafka/kafka.conf` points to the reachable broker IP/port.
- If using Docker Kafka, ensure `KAFKA_ADVERTISED_LISTENERS` matches the address Quake 3 connects to (e.g. `127.0.0.1:9092`).

### `Failed to load SSL CA file`
- Under **Proton / Wine**, either copy your CA PEM file into `<Quake 3 Arena>/q3kafka/ca.crt` and set `ssl.ca.location = q3kafka/ca.crt`, or prefix Linux absolute paths with `Z:/` (e.g. `Z:/home/user/certs/ca.crt`).

### `Kafka broker error_code=3` (`UNKNOWN_TOPIC_OR_PARTITION`)
- Create the topic on your Kafka broker (`quake3-deaths`, `quake3-pickups`, `spawn`, or any custom override topics) or enable `auto.create.topics.enable=true`.

### `Cannot spawn bot: all sv_maxclients slots are in use`
- Increase `sv_maxclients` when launching Quake III Arena (e.g. `+set sv_maxclients 16`).
