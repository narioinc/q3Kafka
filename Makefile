# Makefile for Quake III Arena Kafka Telemetry Mod (kafkaq3)

GAME_DIR := mod/game
BUILD_DIR := build
MOD_OUT := $(BUILD_DIR)/kafkaq3
DIST_DIR := $(BUILD_DIR)/dist
BUNDLE_NAME := kafkaq3-win-x86.zip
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

.PHONY: all builder sync-src dll bundle test install clean

all: dll

builder:
	docker build -f Dockerfile.builder -t q3-mingw-builder .

sync-src:
	cp src/g_kafka.h src/g_kafka.c src/kafka_wire.h src/kafka_wire.c $(GAME_DIR)/

dll: sync-src
	mkdir -p $(MOD_OUT)
	docker run --rm -v "$(CURDIR):/work" -u "$$(id -u):$$(id -g)" q3-mingw-builder \
		i686-w64-mingw32-gcc -shared -O2 -fno-aggressive-loop-optimizations \
		-DWIN32 -DNDEBUG -D_WINDOWS -DBOTLIB -DKAFKA_USE_MBEDTLS \
		-Wno-unused-result -Wno-format-overflow \
		-I$(GAME_DIR) -I/opt/mbedtls-win32/include \
		$(GAME_SRCS_FULL) $(GAME_DIR)/game.def \
		-o $(MOD_OUT)/qagamex86.dll \
		-L/opt/mbedtls-win32/lib -lmbedtls -lmbedx509 -lmbedcrypto \
		-lws2_32 -lbcrypt -static-libgcc -Wl,--enable-stdcall-fixup
	cp mod/kafkaq3/description.txt $(MOD_OUT)/description.txt
	cp mod/kafkaq3/kafka.conf $(MOD_OUT)/kafka.conf
	cp mod/kafkaq3/kafka.cfg $(MOD_OUT)/kafka.cfg
	@echo "Built $(MOD_OUT)/qagamex86.dll (with mbedTLS SSL/TLS support)"

bundle: dll
	mkdir -p $(DIST_DIR)
	cp README.md $(MOD_OUT)/README.md
	rm -f $(DIST_DIR)/$(BUNDLE_NAME) $(DIST_DIR)/$(BUNDLE_NAME).sha256
	(cd $(BUILD_DIR) && zip -r dist/$(BUNDLE_NAME) kafkaq3/qagamex86.dll kafkaq3/kafka.conf kafkaq3/kafka.cfg kafkaq3/description.txt kafkaq3/README.md)
	(cd $(DIST_DIR) && sha256sum $(BUNDLE_NAME) > $(BUNDLE_NAME).sha256)
	@echo "Created release bundle: $(DIST_DIR)/$(BUNDLE_NAME)"

test:
	mkdir -p $(BUILD_DIR)
	docker run --rm --network host -v "$(CURDIR):/work" -u "$$(id -u):$$(id -g)" q3-mingw-builder bash -c "\
		gcc -Wall -Wextra -O2 -DKAFKA_USE_MBEDTLS -I/opt/mbedtls-linux/include \
			src/kafka_wire.c tests/test_kafka_wire.c \
			-L/opt/mbedtls-linux/lib -lmbedtls -lmbedx509 -lmbedcrypto -lpthread \
			-o $(BUILD_DIR)/test_kafka_wire && \
		./$(BUILD_DIR)/test_kafka_wire"

install: dll
	mkdir -p "$(Q3_DIR)/kafkaq3"
	cp $(MOD_OUT)/qagamex86.dll "$(Q3_DIR)/kafkaq3/qagamex86.dll"
	cp $(MOD_OUT)/description.txt "$(Q3_DIR)/kafkaq3/description.txt"
	cp $(MOD_OUT)/kafka.conf "$(Q3_DIR)/kafkaq3/kafka.conf"
	cp $(MOD_OUT)/kafka.cfg "$(Q3_DIR)/kafkaq3/kafka.cfg"
	@echo "Installed kafkaq3 mod to $(Q3_DIR)/kafkaq3"

clean:
	rm -rf $(BUILD_DIR)
