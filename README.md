<p align="center">
  <img src="assets/q3kafka-logo.svg" alt="q3kafka logo" width="128" />
</p>

<h1 align="center">q3kafka — Quake III Arena Kafka Telemetry &amp; Bot-Spawn Mod</h1>

<p align="center">
  <a href="https://github.com/narioinc/q3Kafka/actions/workflows/release.yml"><img src="https://github.com/narioinc/q3Kafka/actions/workflows/release.yml/badge.svg?branch=main" alt="Build &amp; Release" /></a>
  <a href="https://github.com/narioinc/q3Kafka/actions/workflows/quality-gates.yml"><img src="https://github.com/narioinc/q3Kafka/actions/workflows/quality-gates.yml/badge.svg?branch=main" alt="Quality Gates" /></a>
  <a href="https://github.com/narioinc/q3Kafka/releases/latest"><img src="https://img.shields.io/github/v/release/narioinc/q3Kafka?label=release&amp;color=ff6b35" alt="Latest Release" /></a>
  <a href="https://github.com/narioinc/q3Kafka/actions/workflows/docs-pages.yml"><img src="https://github.com/narioinc/q3Kafka/actions/workflows/docs-pages.yml/badge.svg?branch=main" alt="Docs Pages" /></a>
</p>

<p align="center">
  <a href="https://narioinc.github.io/q3Kafka/"><strong>Documentation (GitHub Pages)</strong></a> ·
  <a href="https://github.com/narioinc/q3Kafka/releases/latest"><strong>Download Release Bundles</strong></a> ·
  <a href="https://narioinc.github.io/q3Kafka/docs/installation"><strong>Install Guide</strong></a> ·
  <a href="https://narioinc.github.io/q3Kafka/docs/configuration"><strong>Configuration</strong></a>
</p>

<p align="center">
  <img src="assets/q3kafka-hero.svg" alt="q3kafka — Quake III Arena Kafka Telemetry &amp; Bot-Spawn Mod" width="100%" />
</p>

A native Quake III Arena (Point Release 1.32) game module (`qagamex86.dll`) that streams real-time in-game combat and item telemetry directly to **Apache Kafka** over **PLAINTEXT** or **SSL/TLS** (including custom CA verification and mutual TLS), and optionally consumes a `spawn` topic to dynamically spawn named bots.

> Full interactive documentation is live at **[narioinc.github.io/q3Kafka](https://narioinc.github.io/q3Kafka/)** (source in [`docs/`](docs/)).

---

## 1. Purpose

Quake III Arena's built-in `games.log` only writes minimal text lines and requires external log tailers to extract basic kill/item lines. **`q3kafka`** hooks directly into the live Quake III Arena server/game engine (`player_die()` in `g_combat.c` and `Touch_Item()` in `g_items.c`) so every death and item pickup is captured with full engine state and published directly to Kafka as structured JSON:

- **Deaths stream** (default topic: `quake3-deaths`): Captures every death event — human player kills, human player deaths, suicides, bot-on-bot kills, and world/environmental deaths (lava, falling, void, crush, telefrag). Includes killer & victim identities, bot skill, weapon/means-of-death, splash vs. direct hit, damage dealt, gib status, airborne (airshot) flag, 3D positions & velocity, Euclidean kill distance, remaining killer health/armor, scores, awards, active powerups, map metadata, and match timestamps.
- **Item Pickups stream** (default topic: `quake3-pickups`): Captures every weapon, ammo, health, armor, powerup, holdable item, and CTF flag pickup by players and bots. Includes before/after health, armor, and ammo values, item category/classname/quantity, dropped vs. map-spawned flag, respawn timer, 3D coordinates, and player state.
- **Match Lifecycle & Scoreboard stream** (default topic: `quake3-matches`): Publishes `match_start` on map load and `match_end` at intermission with the complete ranked scoreboard (score, deaths, accuracy %, captures, awards, team scores, match duration).
- **CTF & Team Objectives stream** (default topic: `quake3-objectives`): Publishes `flag_taken`, `flag_captured`, `flag_returned`, and `flag_auto_returned` with actor stats, flag team, 3D position, and updated team scores.
- **Player Sessions & Chat stream** (default topic: `quake3-sessions`): Publishes `client_join`, `client_disconnect` (with final score, deaths, accuracy %, play time), and `client_chat` (`all`, `team`, `tell` messages).
- **Per-Message-Type Topic Routing**: Any individual death type (`player_kill`, `player_death`, `player_suicide`, `bot_kill`, `bot_suicide`, `bot_world_death`) or pickup category (`weapon`, `ammo`, `health`, `armor`, `powerup`, `holdable`, `team_flag`) can be routed to its own Kafka topic via an external config file, automatically falling back to the default topic when omitted.
- **Dynamic Bot Spawning from Kafka (`spawn` topic, optional)**: Optionally consumes a configurable Kafka topic (default: `spawn`) where each message supplies a up-to-16-character bot name and an optional Quake 3 bot type (random bot type if omitted). Enforces a maximum of **8 concurrently active Kafka-spawned bots** — pausing Kafka reads at 8 and only reading/spawning the next queued message when a spawned bot is killed and the count falls below 8.

### How It Works Under the Hood

- **Zero External Runtime DLLs**: The mod compiles to a standalone 32-bit Windows PE DLL (`qagamex86.dll`) that imports only standard OS libraries (`WS2_32.dll`, `bcrypt.dll`, `KERNEL32.dll`, `msvcrt.dll`). **mbedTLS 3.6.2** is statically linked for SSL/TLS.
- **Native Kafka Wire Protocol**: Implements Apache Kafka's binary protocol (`ProduceRequest v3` + `RecordBatch v2` with CRC32-C), compatible with Apache Kafka `0.11` through `4.x` (and Kafka-compatible brokers such as Redpanda/Confluent).
- **Non-Blocking Gameplay**: Events are serialized and pushed into a lock-protected in-memory ring buffer (`512` slots) and sent asynchronously by a background worker thread over a persistent TCP/TLS connection, so game ticks never stutter even if Kafka is unreachable or reconnecting.

---

## 2. Repository Layout

```text
.
├── src/
│   ├── kafka_wire.h / kafka_wire.c   # Pure-C multi-topic Kafka wire protocol producer (PLAINTEXT + mbedTLS SSL/TLS)
│   └── g_kafka.h / g_kafka.c         # External config loader, topic router, death & pickup JSON telemetry
├── mod/
│   ├── game/                         # Quake III Arena 1.32 game module source with Kafka hooks
│   └── q3kafka/
│       ├── kafka.conf                # Default external key=value configuration file
│       ├── kafka.cfg                 # Optional Quake 3 CVar config file
│       └── description.txt           # Mod title displayed in Quake 3's Mods menu
├── tests/
│   └── test_kafka_wire.c             # Standalone Linux unit tests (PLAINTEXT & SSL/TLS multi-topic)
├── scripts/
│   ├── gen_kafka_certs.sh            # Generates local CA & PKCS12 keystore for Kafka SSL testing
│   ├── run_quake3_kafka.sh           # Launches local Quake 3 Arena in windowed mode via Proton/Wine
│   └── consume_deaths.sh             # Consumes and prints messages from any Kafka topic
├── Dockerfile.builder                # Reproducible Debian + MinGW-w64 i686 + static mbedTLS 3.6.2 builder
├── docker-compose.yml                # Local Apache Kafka 3.9.0 (KRaft) with PLAINTEXT:9092 & SSL:9094
└── Makefile                          # Build, unit test, and install targets
```

---

## 3. Prerequisites

- **To build**:
  - Docker (used by `Dockerfile.builder` to cross-compile `qagamex86.dll` with `i686-w64-mingw32-gcc` and static mbedTLS 3.6.2)
  - `make`
- **To run with Quake III Arena**:
  - An existing **Quake III Arena 1.32** installation (with `quake3.exe` and `baseq3/pak0.pk3`..`pak8.pk3`).
  - On **Linux**: Steam **Proton** (recommended) or **Wine**.
  - On **Windows**: Runs natively with `quake3.exe`.
- **To receive messages**:
  - Any reachable Apache Kafka broker (`PLAINTEXT` or `SSL`), or the included local Docker Compose Kafka 3.9.0 broker.

---

## 4. Installing from a Pre-Built Release Bundle (Recommended)

Every commit to `main` automatically builds and publishes zero-dependency release bundles (statically linked with mbedTLS 3.6.2) for both **vanilla Quake III Arena 1.32** and **`ioquake3`** via GitHub Actions ([`.github/workflows/release.yml`](.github/workflows/release.yml)):

| Release Bundle | Target Engine & Platform | Binary |
|---|---|---|
| **`q3kafka-universal.zip`** | **All Windows & Linux platforms below in one zip** | All 4 binaries |
| `q3kafka-win-x86.zip` | Vanilla Quake III Arena 1.32 (Windows & Linux Proton/Wine) & 32-bit `ioquake3` | `qagamex86.dll` |
| `q3kafka-win-x86_64.zip` | 64-bit Windows `ioquake3` | `qagamex86_64.dll` |
| `q3kafka-linux-x86_64.zip` | 64-bit Linux `ioquake3`, Steam Deck, Docker `ioq3ded` | `qagamex86_64.so` |
| `q3kafka-linux-arm64.zip` | ARM64 Linux `ioquake3` (Raspberry Pi 4/5, ARM cloud servers) | `qagameaarch64.so` |

> **macOS (Apple Silicon) users**: Pre-built macOS bundles are not published in GitHub Releases; see **Step 3** below to build `qagamearm64.dylib` locally with Homebrew (`brew install mbedtls`) and `make macos-arm64`.

1. Download your platform zip (or **`q3kafka-universal.zip`**) from [GitHub Releases](https://github.com/narioinc/q3Kafka/releases/latest).
2. Extract it directly into your existing `Quake 3 Arena/` or `ioquake3/` directory (creates `q3kafka/`).
3. Edit `q3kafka/kafka.conf` with your Kafka broker, protocol (`PLAINTEXT` or `SSL`), and topics (see Section 6).
4. Launch with `+set fs_game q3kafka +set sv_pure 0 +set vm_game 0 +set sv_maxclients 16` (see Section 7).

---

## 5. Building from Source (Optional)

### Step 1: Build the Multi-Arch Cross-Compiler Image (one-time)

```bash
make builder
```

This builds `q3-mingw-builder` with `i686-w64-mingw32-gcc`, `x86_64-w64-mingw32-gcc`, `gcc` (`x86_64`), `aarch64-linux-gnu-gcc`, and static `mbedTLS 3.6.2` for all 4 targets.

### Step 2: Compile Binaries & Release Bundles

```bash
make bundle-win-x86        # Vanilla Q3A 1.32 (qagamex86.dll)
make bundle-win-x86_64     # Windows x86_64 ioquake3 (qagamex86_64.dll)
make bundle-linux-x86_64   # Linux x86_64 ioquake3 (qagamex86_64.so)
make bundle-linux-arm64    # Linux ARM64 ioquake3 (qagameaarch64.so)
make bundle-all-docker     # Build all 4 bundles above
```

Output artifacts are placed in `build/q3kafka/`:
- `build/q3kafka/qagamex86.dll`
- `build/q3kafka/kafka.conf`
- `build/q3kafka/kafka.cfg`
- `build/q3kafka/description.txt`

### Step 3: Install into Your Existing Quake III Arena Folder

```bash
# Default Q3_DIR is /home/narioinc/.steam/debian-installation/steamapps/common/Quake 3 Arena
make install

# Or specify your custom Quake 3 Arena installation directory:
make install Q3_DIR="/path/to/Quake 3 Arena"
```

This copies the mod files into `<Quake 3 Arena>/q3kafka/`. Your existing `baseq3/` folder is never modified.

### Optional: Run the Producer Unit Tests

With the local Kafka broker running (see Section 6), run:

```bash
make test
```

This tests synchronous and asynchronous multi-topic publishing over both `PLAINTEXT` (`127.0.0.1:9092`) and CA-verified `SSL/TLS` (`127.0.0.1:9094`).

---

## 6. Configuration

### External Config File (`kafka.conf`)

On every map start (and whenever `kafka_reconnect` is run in the console), the mod automatically loads the external key/value file specified by the `g_kafkaConfigFile` CVar (default: `q3kafka/kafka.conf` relative to the Quake 3 Arena directory, or any absolute path).

Edit `<Quake 3 Arena>/q3kafka/kafka.conf` directly:

```properties
# Master toggle (1 = enabled, 0 = disabled)
enabled = 1

# Kafka broker connectivity
bootstrap.servers = 127.0.0.1:9092
security.protocol = PLAINTEXT        # PLAINTEXT or SSL

# SSL / TLS settings (used when security.protocol = SSL)
# Paths can be relative to the Quake 3 Arena directory (e.g. q3kafka/ca.crt)
# or absolute (under Proton/Wine, Linux paths are accessible via Z:/path/to/file)
ssl.ca.location =
ssl.certificate.location =
ssl.key.location =
ssl.key.password =
ssl.insecure = 0                     # Set to 1 only to skip cert verification on dev brokers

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

# Optional per-death-type topic overrides (falls back to topic.deaths)
# topic.deaths.player_kill =
# topic.deaths.player_death =
# topic.deaths.player_suicide =
# topic.deaths.bot_kill =
# topic.deaths.bot_suicide =
# topic.deaths.bot_world_death =

# Optional per-pickup-type topic overrides (falls back to topic.pickups)
# topic.pickups.weapon =
# topic.pickups.ammo =
# topic.pickups.health =
# topic.pickups.armor =
# topic.pickups.powerup =
# topic.pickups.holdable =
# topic.pickups.team_flag =

# Dynamic Bot Spawning from Kafka (optional, disabled by default)
spawn.enabled = 0                    # 0 = disabled, 1 = enabled
spawn.topic = spawn                  # Kafka topic to consume spawn messages from
spawn.max_bots = 8                   # Max concurrently active spawned bots (1..8)
spawn.default_skill = 2              # Default bot skill (1..5) if omitted in message
spawn.offset.reset = earliest        # earliest or latest
spawn.max_age_seconds = 1800         # Skip messages older than N seconds (default 1800 = 30 min; 0 = disabled)
```

### Dynamic Bot Spawning (`spawn` Topic)

Enable in `q3kafka/kafka.conf` with `spawn.enabled = 1` (or `+set g_kafkaSpawnEnabled 1`). Ensure `sv_maxclients` is large enough for the human player plus up to 8 bots (e.g. `+set sv_maxclients 16`, which `scripts/run_quake3_kafka.sh` sets automatically).

**Supported message formats on the `spawn` topic:**

- **JSON** (optional `bot_type`, `skill`, `team`):
  ```json
  {"name": "CyberSarge99", "bot_type": "sarge"}
  {"name": "GhostRider"}
  {"name": "ApexRail", "bot_type": "xaero", "skill": 4, "team": "red"}
  ```
- **Plain text** (`<name>` or `<name> <bot_type>` / `<name>,<bot_type>` / `<name>:<bot_type>`):
  ```text
  CyberSarge99 sarge
  GhostRider
  ```

**Configuration parameters:**

| `kafka.conf` Key | Matching CVar | Default | Description |
|---|---|---|---|
| `spawn.enabled` | `g_kafkaSpawnEnabled` | `0` | Enable (`1`) or disable (`0`) consuming the spawn topic |
| `spawn.topic` | `g_kafkaSpawnTopic` | `spawn` | Kafka topic to read bot spawn requests from |
| `spawn.max_bots` | `g_kafkaSpawnMaxBots` | `8` | Max concurrently active Kafka-spawned bots (`1..8`) |
| `spawn.default_skill` | `g_kafkaSpawnDefaultSkill` | `2` | Default bot skill (`1..5`) when omitted in message |
| `spawn.offset.reset` | `g_kafkaSpawnOffsetReset` | `earliest` | Starting offset on map load (`earliest` or `latest`) |
| `spawn.max_age_seconds` | `g_kafkaSpawnMaxAgeSeconds` | `1800` | Max message age in seconds (`1800` = 30 min); older messages are skipped (`0` = disable filtering) |

**Behavior:**
- Bot names are sanitized and capped at **16 characters**.
- If `bot_type` is omitted (or unrecognized), a random Quake III Arena bot character (e.g. `Sarge`, `Visor`, `Daemia`, `Klesk`, `Anarki`, `Xaero`, etc.) is chosen automatically.
- At most **`spawn.max_bots`** (default & hard cap: **8**) Kafka-spawned bots can be active at once. Once 8 are active, the consumer pauses and waits; when any Kafka-spawned bot is killed, its death event is still published to `quake3-deaths`, the bot is removed from the match, and the consumer resumes to read and spawn the next queued message.
- **Message age filtering (`spawn.max_age_seconds`)**:
  - Defaults to **`1800` seconds (30 minutes)**.
  - Each message's Kafka record timestamp (`CreateTime`) is compared against the current UTC wall-clock time when the mod picks it up.
  - **Example**: If `spawn.max_age_seconds = 600` (10 minutes) and a message was produced at `10:00 AM` but not picked up until `10:15 AM` (age = 900s > 600s), the mod ignores it, increments `skippedExpired` (visible in `kafka_status`), and continues reading newer messages until it reaches one within the 10-minute window.
  - Set `spawn.max_age_seconds = 0` to accept messages regardless of age.

**Example — queueing bots into the `spawn` topic:**
```bash
docker exec quake3-kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --create --if-not-exists --topic spawn --partitions 1 --replication-factor 1

docker exec -i quake3-kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic spawn <<'EOF'
{"name":"AlphaBot01","bot_type":"sarge"}
{"name":"BravoBot02"}
DeltaBot04 ranger
EOF
```

### SSL / TLS Examples

**Server-authenticated TLS (custom CA):**
```properties
bootstrap.servers = kafka.example.com:9094
security.protocol = SSL
ssl.ca.location = q3kafka/ca.crt
ssl.insecure = 0
```

**Mutual TLS (mTLS with client certificate & key):**
```properties
bootstrap.servers = kafka.example.com:9094
security.protocol = SSL
ssl.ca.location = q3kafka/ca.crt
ssl.certificate.location = q3kafka/client.crt
ssl.key.location = q3kafka/client.key
ssl.key.password = optional-passphrase
```

**Self-signed dev broker (skip certificate verification):**
```properties
bootstrap.servers = 127.0.0.1:9094
security.protocol = SSL
ssl.insecure = 1
```

### Per-Message-Type Topic Routing

| Event Category | Message Type | Config Key | Fallback Default |
|---|---|---|---|
| Death | Human killed bot/player | `topic.deaths.player_kill` | `topic.deaths` (`quake3-deaths`) |
| Death | Human killed by bot/player/world | `topic.deaths.player_death` | `topic.deaths` (`quake3-deaths`) |
| Death | Human suicide | `topic.deaths.player_suicide` | `topic.deaths` (`quake3-deaths`) |
| Death | Bot killed bot | `topic.deaths.bot_kill` | `topic.deaths` (`quake3-deaths`) |
| Death | Bot suicide | `topic.deaths.bot_suicide` | `topic.deaths` (`quake3-deaths`) |
| Death | Bot died to world/hazard | `topic.deaths.bot_world_death` | `topic.deaths` (`quake3-deaths`) |
| Pickup | Weapons (Rocket Launcher, Railgun, etc.) | `topic.pickups.weapon` | `topic.pickups` (`quake3-pickups`) |
| Pickup | Ammo boxes (Rockets, Slugs, Shells, etc.) | `topic.pickups.ammo` | `topic.pickups` (`quake3-pickups`) |
| Pickup | Health (5/25/50/Mega Health) | `topic.pickups.health` | `topic.pickups` (`quake3-pickups`) |
| Pickup | Armor (Shard, Combat, Heavy Armor) | `topic.pickups.armor` | `topic.pickups` (`quake3-pickups`) |
| Pickup | Powerups (Quad, Haste, Battlesuit, etc.) | `topic.pickups.powerup` | `topic.pickups` (`quake3-pickups`) |
| Pickup | Holdables (Medkit, Personal Teleporter) | `topic.pickups.holdable` | `topic.pickups` (`quake3-pickups`) |
| Pickup | CTF Flags | `topic.pickups.team_flag` | `topic.pickups` (`quake3-pickups`) |

### In-Game Console Commands

Open the Quake 3 console (`~`) while in a match:

- `kafka_status` — displays the loaded config path, broker, protocol (`PLAINTEXT`/`SSL`), active default topics, delivery counters (`enqueued`, `sent`, `failed`, `dropped`), and last error message if any.
- `kafka_reconnect` — reloads `g_kafkaConfigFile` and reconnects the Kafka producer immediately without restarting the map.

---

## 7. Running with an Existing Quake III Arena Install

### Step 1: Start a Kafka Broker (or Use Your Own)

If you want a local test broker supporting both `PLAINTEXT` (`127.0.0.1:9092`) and `SSL` (`127.0.0.1:9094`):

```bash
./scripts/gen_kafka_certs.sh
cp certs/ca.crt "/path/to/Quake 3 Arena/q3kafka/ca.crt"   # needed only if testing SSL

docker compose up -d --wait

# Create the default topics (and any custom per-type topics you configured)
docker exec quake3-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic quake3-deaths --partitions 1 --replication-factor 1
docker exec quake3-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic quake3-pickups --partitions 1 --replication-factor 1
```

### Step 2: Watch Incoming Messages

In a separate terminal:

```bash
# Stream death events:
./scripts/consume_deaths.sh quake3-deaths

# Stream pickup events:
./scripts/consume_deaths.sh quake3-pickups
```

### Step 3: Launch Quake III Arena with the Mod

> **Important:** Because Quake III Arena defaults to QVM bytecode (`vm_game 2`), you **must** pass `+set fs_game q3kafka +set sv_pure 0 +set vm_game 0` so `quake3.exe` loads the native `q3kafka/qagamex86.dll`.

#### Option A: Linux (Steam Proton / Wine) via Helper Script

```bash
# Windowed mode on q3dm17 using <Quake 3 Arena>/q3kafka/kafka.conf:
./scripts/run_quake3_kafka.sh q3dm17

# Point to a custom external config file:
KAFKA_CONFIG="Z:/path/to/custom-kafka.conf" ./scripts/run_quake3_kafka.sh q3dm17
```

#### Option B: Windows (Native `quake3.exe`)

```bat
cd "C:\Program Files (x86)\Steam\steamapps\common\Quake 3 Arena"
quake3.exe +set fs_game q3kafka +set sv_pure 0 +set vm_game 0 +set r_fullscreen 0 +set g_kafkaConfigFile q3kafka/kafka.conf +map q3dm17 +addbot sarge 2 +addbot visor 2
```

#### Option C: Steam Launch Options

In Steam, right-click **Quake III Arena → Properties → Launch Options** and set:

```text
+set fs_game q3kafka +set sv_pure 0 +set vm_game 0 +set r_fullscreen 0 +set g_kafkaConfigFile q3kafka/kafka.conf
```

---

## 8. Event Message Formats

Every Kafka message uses partition key `<map_name>:<player_or_victim_name>` (e.g. `q3dm17:Crash`) and a UTF-8 JSON value.

### Sample Death Event (`event_category: "death"`)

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
    "awards": { "impressive": 0, "excellent": 0, "gauntlet": 0, "defend": 0, "assist": 0, "captures": 0 },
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

### Sample Item Pickup Event (`event_category: "pickup"`)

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

---

## 9. Troubleshooting

- **Mod isn't loading (`gamename` still shows `baseq3`)**: Ensure you launched with `+set fs_game q3kafka +set sv_pure 0 +set vm_game 0` and that `<Quake 3 Arena>/q3kafka/qagamex86.dll` exists.
- **No messages arriving in Kafka**: Open the Quake 3 console (`~`) and run `kafka_status`. Check `enqueued`, `sent`, `failed`, and `last_err`:
  - `TCP connect failed`: Verify `bootstrap.servers` host/port and that your Kafka broker is listening on that interface.
  - `Failed to load SSL CA file`: Under Proton/Wine, either place the PEM file inside `<Quake 3 Arena>/q3kafka/` and use a relative path (`q3kafka/ca.crt`), or prefix Linux absolute paths with `Z:/` (e.g. `Z:/home/user/certs/ca.crt`).
  - `Kafka broker error_code=3` (`UNKNOWN_TOPIC_OR_PARTITION`): Create the topic on the broker or enable `auto.create.topics.enable=true`.
- **Windowed mode resolution**: Change `+set r_mode 4` (800×600) to `6` (1024×768) or `8` (1280×1024) in `scripts/run_quake3_kafka.sh`.
