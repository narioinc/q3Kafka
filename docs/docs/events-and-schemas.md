---
sidebar_position: 5
title: Events & JSON Schemas
---

# Events & JSON Schemas

Every message published by `q3kafka` has:
- **Partition key**: `<map_name>:<player_or_victim_name>` (e.g. `q3dm17:Crash`)
- **Timestamp**: Kafka `CreateTime` in UTC epoch milliseconds
- **Value**: Compact UTF-8 JSON object (`schema_version: 1`)

## Death Event (`event_category: "death"`)

Published whenever any player or bot dies in `player_die()`.

```json
{
  "schema_version": 1,
  "event_category": "death",
  "match_id": "1795943225740",
  "event_seq": 2,
  "event_type": "bot_kill",
  "player_involved": false,
  "timestamp_utc": "2026-11-29T09:07:13.528Z",
  "timestamp_ms": 1795943233528,
  "match_time_ms": 7250,
  "match_time_formatted": "00:07.250",
  "server_time_ms": 7250,
  "map": { "name": "q3dm17", "title": "The Longest Yard" },
  "game": {
    "gametype_id": 0,
    "gametype": "FFA",
    "hostname": "noname",
    "fraglimit": 20,
    "timelimit": 0,
    "capturelimit": 8,
    "bot_skill": 2,
    "team_scores": { "red": 0, "blue": 0 }
  },
  "weapon": {
    "mod_id": 7,
    "mod_name": "MOD_ROCKET_SPLASH",
    "name": "Rocket Launcher",
    "is_splash": true,
    "inflictor_classname": "worldspawn"
  },
  "killer": {
    "client_num": 1,
    "name": "Visor",
    "raw_name": "Visor",
    "is_bot": true,
    "is_world": false,
    "team": "free",
    "model": "visor",
    "bot_skill": " 3.00",
    "health": 10,
    "armor": 0,
    "active_weapon": "Rocket Launcher",
    "score": 1,
    "deaths": 0,
    "awards": {
      "impressive": 0,
      "excellent": 0,
      "gauntlet": 0,
      "defend": 0,
      "assist": 0,
      "captures": 0
    },
    "position": { "x": 246.1, "y": 944.1, "z": 352.3 },
    "powerups": []
  },
  "victim": {
    "client_num": 3,
    "name": "Crash",
    "raw_name": "Crash",
    "is_bot": true,
    "team": "free",
    "model": "crash",
    "bot_skill": " 3.00",
    "held_weapon": "Machinegun",
    "score": 0,
    "deaths": 1,
    "position": { "x": 57.3, "y": 764.4, "z": 352.1 },
    "velocity": { "x": -222.3, "y": -317.8, "z": 205.8 },
    "airborne": false,
    "powerups": []
  },
  "combat": {
    "damage": 63,
    "final_health": -46,
    "gibbed": true,
    "is_self_kill": false,
    "is_world_kill": false,
    "is_team_kill": false,
    "distance_units": 260.7,
    "was_excellent_multikill": false,
    "was_gauntlet_humiliation": false
  }
}
```

## Item Pickup Event (`event_category: "pickup"`)

Published whenever any player or bot picks up a weapon, ammo, health, armor, powerup, holdable, or CTF flag in `Touch_Item()`.

```json
{
  "schema_version": 1,
  "event_category": "pickup",
  "match_id": "1795944035772",
  "event_seq": 1,
  "event_type": "bot_pickup",
  "player_involved": false,
  "timestamp_utc": "2026-11-29T09:20:37.871Z",
  "timestamp_ms": 1795944037871,
  "match_time_ms": 2500,
  "match_time_formatted": "00:02.500",
  "server_time_ms": 2500,
  "map": { "name": "q3dm17", "title": "The Longest Yard" },
  "game": {
    "gametype_id": 0,
    "gametype": "FFA",
    "hostname": "noname",
    "fraglimit": 20,
    "timelimit": 0,
    "capturelimit": 8
  },
  "player": {
    "client_num": 2,
    "name": "Ranger",
    "raw_name": "Ranger",
    "is_bot": true,
    "team": "free",
    "model": "ranger",
    "bot_skill": " 3.00",
    "health_before": 107,
    "health_after": 107,
    "armor_before": 0,
    "armor_after": 0,
    "ammo_before": 0,
    "ammo_after": 5,
    "active_weapon": "Machinegun",
    "score": 0,
    "deaths": 0,
    "position": { "x": 378.0, "y": -498.0, "z": 352.0 },
    "powerups": []
  },
  "item": {
    "category": "ammo",
    "classname": "ammo_rockets",
    "name": "Rockets",
    "tag": 5,
    "quantity": 5,
    "was_dropped": false,
    "already_owned": false,
    "respawn_seconds": 40,
    "position": { "x": 368.0, "y": -464.0, "z": 343.1 }
  }
}
```

## Match Lifecycle & Scoreboard (`event_category: "match"`)

Published to `topic.matches` (default `quake3-matches`) on map start (`match_start`) and intermission (`match_end`):

```json
{
  "schema_version": 1,
  "event_category": "match",
  "match_id": "1796790255120",
  "event_seq": 2,
  "event_type": "match_end",
  "timestamp_utc": "2026-12-09T04:29:15.120Z",
  "timestamp_ms": 1796790555120,
  "match_duration_ms": 300000,
  "map": { "name": "q3ctf1", "title": "Dueling Keeps" },
  "game": {
    "gametype_id": 4,
    "gametype": "Capture the Flag",
    "fraglimit": 0,
    "timelimit": 0,
    "capturelimit": 8,
    "team_scores": { "red": 8, "blue": 5 }
  },
  "scoreboard": [
    {
      "rank": 1,
      "client_num": 0,
      "name": "UnnamedPlayer",
      "is_bot": false,
      "team": "red",
      "score": 42,
      "deaths": 7,
      "accuracy_pct": 38,
      "captures": 5,
      "impressive": 2,
      "excellent": 1,
      "gauntlet": 0
    }
  ]
}
```

## CTF & Team Objectives (`event_category: "objective"`)

Published to `topic.objectives` (default `quake3-objectives`) for `flag_taken`, `flag_captured`, `flag_returned`, and `flag_auto_returned`:

```json
{
  "schema_version": 1,
  "event_category": "objective",
  "match_id": "1796790255120",
  "event_seq": 3,
  "event_type": "flag_captured",
  "player_involved": true,
  "timestamp_utc": "2026-12-09T04:26:12.400Z",
  "timestamp_ms": 1796790372400,
  "match_time_ms": 117280,
  "map": { "name": "q3ctf1", "title": "Dueling Keeps" },
  "game": { "gametype_id": 4, "gametype": "Capture the Flag", "team_scores": { "red": 1, "blue": 0 } },
  "objective": { "type": "flag_captured", "flag_team": "blue", "position": { "x": -1024.0, "y": 0.0, "z": 128.0 } },
  "actor": { "client_num": 0, "name": "UnnamedPlayer", "is_bot": false, "team": "red", "score": 15, "captures": 1, "health": 82, "armor": 50 }
}
```

## Player Sessions & Chat (`event_category: "session"`)

Published to `topic.sessions` (default `quake3-sessions`) for `client_join`, `client_disconnect`, and `client_chat`:

```json
{
  "schema_version": 1,
  "event_category": "session",
  "match_id": "1796790255120",
  "event_seq": 10,
  "event_type": "client_chat",
  "player_involved": true,
  "timestamp_utc": "2026-12-09T04:24:18.105Z",
  "timestamp_ms": 1796790258105,
  "server_time_ms": 4850,
  "map": { "name": "q3ctf1" },
  "chat": {
    "mode": "all",
    "sender_client_num": 4,
    "sender": "UnnamedPlayer",
    "is_bot": false,
    "recipient": "",
    "message": "Hello Kafka Telemetry!"
  }
}
```
