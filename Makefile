# Makefile for q3kafka — Quake III Arena & ioquake3 Kafka Telemetry & Bot-Spawn Mod

GAME_DIR := mod/game
BUILD_DIR := build
MOD_OUT := $(BUILD_DIR)/q3kafka
DIST_DIR := $(BUILD_DIR)/dist
Q3_DIR := /home/narioinc/.steam/debian-installation/steamapps/common/Quake 3 Arena

GAME_SRCS := \
	g_main.c g_syscalls.c \
	bg_misc.c bg_pmove.c bg_slidemove.c \
	q_math.c q_shared.c \
	ai_chat.c ai_cmd.c ai_dmnet.c ai_dmq3.c ai_main.c ai_team.c ai_vcmd.c \
	g_active.c g_arenas.c g_bot.c g_client.c g_cmds.c g_combat.c \
	g_items.c g_mem.c g_misc.c g_missile.c g_mover.c g_session.c \
	g_spawn.c g_svcmds.c g_target.c g_team.c g_trigger.c g_utils.c g_weapon.c \
	g_kafka.c kafka_wire.c

GAME_SRCS_FULL := $(addprefix $(GAME_DIR)/,$(GAME_SRCS))
COMMON_CFLAGS := -shared -O2 -DNDEBUG -DBOTLIB -DKAFKA_USE_MBEDTLS -Wno-unused-result
GCC_CFLAGS := $(COMMON_CFLAGS) -fno-aggressive-loop-optimizations -Wno-format-overflow

.PHONY: all builder sync-src stage-meta \
	dll win-x86 win-x86_64 linux-x86_64 linux-arm64 macos-arm64 build-all-docker \
	bundle bundle-win-x86 bundle-win-x86_64 bundle-linux-x86_64 bundle-linux-arm64 bundle-macos-arm64 bundle-all-docker \
	test install clean

all: win-x86

builder:
	docker build -f Dockerfile.builder -t q3-mingw-builder .

sync-src:
	cp src/g_kafka.h src/g_kafka.c src/kafka_wire.h src/kafka_wire.c $(GAME_DIR)/

stage-meta:
	mkdir -p $(MOD_OUT) $(DIST_DIR)
	cp mod/q3kafka/description.txt $(MOD_OUT)/description.txt
	cp mod/q3kafka/kafka.conf $(MOD_OUT)/kafka.conf
	cp mod/q3kafka/kafka.cfg $(MOD_OUT)/kafka.cfg
	cp README.md $(MOD_OUT)/README.md

# --- Windows x86 (i386) — Vanilla Quake III Arena 1.32 & 32-bit ioquake3 ---
dll: win-x86
win-x86: sync-src stage-meta
	docker run --rm -v "$(CURDIR):/work" -u "$$(id -u):$$(id -g)" q3-mingw-builder \
		i686-w64-mingw32-gcc $(GCC_CFLAGS) -DWIN32 -D_WINDOWS \
		-I$(GAME_DIR) -I/opt/mbedtls-win32/include \
		$(GAME_SRCS_FULL) $(GAME_DIR)/game.def \
		-o $(MOD_OUT)/qagamex86.dll \
		-L/opt/mbedtls-win32/lib -lmbedtls -lmbedx509 -lmbedcrypto \
		-lws2_32 -lbcrypt -static-libgcc -Wl,--enable-stdcall-fixup
	@echo "Built $(MOD_OUT)/qagamex86.dll (win-x86)"

# --- Windows x86_64 (amd64) — 64-bit Windows ioquake3 ---
win-x86_64: sync-src stage-meta
	docker run --rm -v "$(CURDIR):/work" -u "$$(id -u):$$(id -g)" q3-mingw-builder \
		x86_64-w64-mingw32-gcc $(GCC_CFLAGS) -DWIN32 -D_WINDOWS \
		-I$(GAME_DIR) -I/opt/mbedtls-win64/include \
		$(GAME_SRCS_FULL) $(GAME_DIR)/game.def \
		-o $(MOD_OUT)/qagamex86_64.dll \
		-L/opt/mbedtls-win64/lib -lmbedtls -lmbedx509 -lmbedcrypto \
		-lws2_32 -lbcrypt -static-libgcc
	@echo "Built $(MOD_OUT)/qagamex86_64.dll (win-x86_64)"

# --- Linux x86_64 (amd64) — Native Linux ioquake3, Steam Deck, Docker ioq3ded ---
linux-x86_64: sync-src stage-meta
	docker run --rm -v "$(CURDIR):/work" -u "$$(id -u):$$(id -g)" q3-mingw-builder \
		gcc $(GCC_CFLAGS) -fPIC \
		-I$(GAME_DIR) -I/opt/mbedtls-linux-x86_64/include \
		$(GAME_SRCS_FULL) \
		-o $(MOD_OUT)/qagamex86_64.so \
		-L/opt/mbedtls-linux-x86_64/lib -lmbedtls -lmbedx509 -lmbedcrypto -lpthread -lm
	@echo "Built $(MOD_OUT)/qagamex86_64.so (linux-x86_64)"

# --- Linux ARM64 (aarch64) — Raspberry Pi 4/5 & ARM64 Linux ioquake3/ioq3ded ---
linux-arm64: sync-src stage-meta
	docker run --rm -v "$(CURDIR):/work" -u "$$(id -u):$$(id -g)" q3-mingw-builder \
		aarch64-linux-gnu-gcc $(GCC_CFLAGS) -fPIC \
		-I$(GAME_DIR) -I/opt/mbedtls-linux-arm64/include \
		$(GAME_SRCS_FULL) \
		-o $(MOD_OUT)/qagameaarch64.so \
		-L/opt/mbedtls-linux-arm64/lib -lmbedtls -lmbedx509 -lmbedcrypto -lpthread -lm
	@echo "Built $(MOD_OUT)/qagameaarch64.so (linux-arm64)"

# --- macOS ARM64 (Apple Silicon) — runs natively on macOS runners (requires MBEDTLS_PREFIX) ---
MBEDTLS_MACOS_PREFIX ?= /tmp/mbedtls-macos-arm64
macos-arm64: sync-src stage-meta
	clang -arch arm64 $(COMMON_CFLAGS) -fPIC -dynamiclib \
		-Wno-deprecated-declarations -Wno-return-type \
		-I$(GAME_DIR) -I$(MBEDTLS_MACOS_PREFIX)/include \
		$(GAME_SRCS_FULL) \
		-o $(MOD_OUT)/qagamearm64.dylib \
		$(MBEDTLS_MACOS_PREFIX)/lib/libmbedtls.a \
		$(MBEDTLS_MACOS_PREFIX)/lib/libmbedx509.a \
		$(MBEDTLS_MACOS_PREFIX)/lib/libmbedcrypto.a \
		-lpthread -lm
	@echo "Built $(MOD_OUT)/qagamearm64.dylib (macos-arm64)"

build-all-docker: win-x86 win-x86_64 linux-x86_64 linux-arm64

# --- Per-target release bundles ---
define MAKE_BUNDLE
	rm -f $(DIST_DIR)/$(1).zip $(DIST_DIR)/$(1).zip.sha256
	(cd $(BUILD_DIR) && zip -r dist/$(1).zip q3kafka/$(2) q3kafka/kafka.conf q3kafka/kafka.cfg q3kafka/description.txt q3kafka/README.md)
	(cd $(DIST_DIR) && (command -v sha256sum >/dev/null 2>&1 && sha256sum $(1).zip || shasum -a 256 $(1).zip) > $(1).zip.sha256)
	@echo "Created release bundle: $(DIST_DIR)/$(1).zip"
endef

bundle: bundle-win-x86

bundle-win-x86: win-x86
	$(call MAKE_BUNDLE,q3kafka-win-x86,qagamex86.dll)

bundle-win-x86_64: win-x86_64
	$(call MAKE_BUNDLE,q3kafka-win-x86_64,qagamex86_64.dll)

bundle-linux-x86_64: linux-x86_64
	$(call MAKE_BUNDLE,q3kafka-linux-x86_64,qagamex86_64.so)

bundle-linux-arm64: linux-arm64
	$(call MAKE_BUNDLE,q3kafka-linux-arm64,qagameaarch64.so)

bundle-macos-arm64: macos-arm64
	$(call MAKE_BUNDLE,q3kafka-macos-arm64,qagamearm64.dylib)

bundle-all-docker: bundle-win-x86 bundle-win-x86_64 bundle-linux-x86_64 bundle-linux-arm64

test:
	mkdir -p $(BUILD_DIR)
	docker run --rm --network host -v "$(CURDIR):/work" -u "$$(id -u):$$(id -g)" q3-mingw-builder bash -c "\
		gcc -Wall -Wextra -O2 -DKAFKA_USE_MBEDTLS -I/opt/mbedtls-linux-x86_64/include \
			src/kafka_wire.c tests/test_kafka_wire.c \
			-L/opt/mbedtls-linux-x86_64/lib -lmbedtls -lmbedx509 -lmbedcrypto -lpthread \
			-o $(BUILD_DIR)/test_kafka_wire && \
		./$(BUILD_DIR)/test_kafka_wire"

install: win-x86
	mkdir -p "$(Q3_DIR)/q3kafka"
	cp $(MOD_OUT)/qagamex86.dll "$(Q3_DIR)/q3kafka/qagamex86.dll"
	cp $(MOD_OUT)/description.txt "$(Q3_DIR)/q3kafka/description.txt"
	cp $(MOD_OUT)/kafka.conf "$(Q3_DIR)/q3kafka/kafka.conf"
	cp $(MOD_OUT)/kafka.cfg "$(Q3_DIR)/q3kafka/kafka.cfg"
	@echo "Installed q3kafka mod to $(Q3_DIR)/q3kafka"

clean:
	rm -rf $(BUILD_DIR)
