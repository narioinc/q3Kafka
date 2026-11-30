#!/usr/bin/env bash
set -euo pipefail

STEAM_ROOT="${STEAM_ROOT:-/home/narioinc/.steam/debian-installation}"
Q3_DIR="${Q3_DIR:-$STEAM_ROOT/steamapps/common/Quake 3 Arena}"
PROTON_BIN="${PROTON_BIN:-$STEAM_ROOT/steamapps/common/Proton - Experimental/proton}"
COMPAT_DATA="${COMPAT_DATA:-$STEAM_ROOT/steamapps/compatdata/2200}"

# External config file (defaults to <Quake 3 Arena>/q3kafka/kafka.conf)
KAFKA_CONFIG="${KAFKA_CONFIG:-q3kafka/kafka.conf}"
MAP="${1:-q3dm17}"

if [[ ! -f "$Q3_DIR/q3kafka/qagamex86.dll" ]]; then
    echo "Error: $Q3_DIR/q3kafka/qagamex86.dll not found. Run 'make install' first." >&2
    exit 1
fi

echo "Launching Quake III Arena (windowed) with q3kafka mod..."
echo "  Map:         $MAP"
echo "  Config file: $KAFKA_CONFIG"

Q3_ARGS=(
    +set fs_game q3kafka
    +set sv_pure 0
    +set vm_game 0
    +set sv_maxclients 16
    +set r_fullscreen 0
    +set r_mode 4
    +set g_kafkaConfigFile "$KAFKA_CONFIG"
    +set bot_enable 1
    +set g_gametype 0
    +set fraglimit 20
    +map "$MAP"
    +addbot sarge 2
    +addbot visor 2
    +addbot ranger 2
    "${@:2}"
)

cd "$Q3_DIR"
if [[ -x "$PROTON_BIN" ]]; then
    export STEAM_COMPAT_DATA_PATH="$COMPAT_DATA"
    export STEAM_COMPAT_CLIENT_INSTALL_PATH="$STEAM_ROOT"
    exec "$PROTON_BIN" run "$Q3_DIR/quake3.exe" "${Q3_ARGS[@]}"
else
    exec wine "$Q3_DIR/quake3.exe" "${Q3_ARGS[@]}"
fi
