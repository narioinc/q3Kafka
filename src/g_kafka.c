/*
 * g_kafka.c - Quake III Arena in-game death & item pickup telemetry collector & Kafka publisher.
 *
 * Supports loading connectivity, SSL/TLS, and per-message-type topic configuration
 * from an external key=value config file (default: q3kafka/kafka.conf, configurable
 * via g_kafkaConfigFile) as well as Quake 3 CVars.
 */

#include "g_local.h"
#include "g_kafka.h"

#ifndef Q3_VM
#include "kafka_wire.h"
#include <stdio.h>
#include <ctype.h>
#ifdef _WIN32
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <windows.h>
#else
#include <sys/time.h>
#endif
#endif

/* Extern CVars registered in g_main.c */
extern vmCvar_t g_kafkaConfigFile;
extern vmCvar_t g_kafkaEnabled;
extern vmCvar_t g_kafkaBroker;
extern vmCvar_t g_kafkaSecurityProtocol;
extern vmCvar_t g_kafkaSslCaFile;
extern vmCvar_t g_kafkaSslCertFile;
extern vmCvar_t g_kafkaSslKeyFile;
extern vmCvar_t g_kafkaSslKeyPassword;
extern vmCvar_t g_kafkaSslInsecure;
extern vmCvar_t g_kafkaClientId;
extern vmCvar_t g_kafkaTimeoutMs;

extern vmCvar_t g_kafkaDeathTopic;
extern vmCvar_t g_kafkaPickupTopic;
extern vmCvar_t g_kafkaMatchTopic;
extern vmCvar_t g_kafkaObjectiveTopic;
extern vmCvar_t g_kafkaSessionTopic;
extern vmCvar_t g_kafkaDeathsEnabled;
extern vmCvar_t g_kafkaPickupsEnabled;
extern vmCvar_t g_kafkaMatchesEnabled;
extern vmCvar_t g_kafkaObjectivesEnabled;
extern vmCvar_t g_kafkaSessionsEnabled;

extern vmCvar_t g_kafkaPlayerOnly;
extern vmCvar_t g_kafkaLogFile;
extern vmCvar_t g_kafkaDebug;
extern vmCvar_t g_kafkaSpawnEnabled;
extern vmCvar_t g_kafkaSpawnTopic;
extern vmCvar_t g_kafkaSpawnMaxBots;
extern vmCvar_t g_kafkaSpawnDefaultSkill;
extern vmCvar_t g_kafkaSpawnOffsetReset;
extern vmCvar_t g_kafkaSpawnMaxAgeSeconds;

typedef struct {
	int  enabled;
	char broker[256];
	char security_protocol[32];
	char ssl_ca_file[512];
	char ssl_cert_file[512];
	char ssl_key_file[512];
	char ssl_key_password[128];
	int  ssl_insecure;
	char client_id[64];
	int  timeout_ms;

	int  deaths_enabled;
	int  pickups_enabled;
	int  matches_enabled;
	int  objectives_enabled;
	int  sessions_enabled;
	int  player_only;
	char log_file[256];
	int  debug;

	/* Default topics */
	char topic_deaths[128];
	char topic_pickups[128];
	char topic_matches[128];
	char topic_objectives[128];
	char topic_sessions[128];

	/* Optional per-death-type topic overrides (empty => fall back to topic_deaths) */
	char topic_deaths_player_kill[128];
	char topic_deaths_player_death[128];
	char topic_deaths_player_suicide[128];
	char topic_deaths_bot_kill[128];
	char topic_deaths_bot_suicide[128];
	char topic_deaths_bot_world_death[128];

	/* Optional per-pickup-type topic overrides (empty => fall back to topic_pickups) */
	char topic_pickups_weapon[128];
	char topic_pickups_ammo[128];
	char topic_pickups_health[128];
	char topic_pickups_armor[128];
	char topic_pickups_powerup[128];
	char topic_pickups_holdable[128];
	char topic_pickups_team_flag[128];

	/* Optional per-match-type overrides */
	char topic_matches_start[128];
	char topic_matches_end[128];

	/* Optional per-objective-type overrides */
	char topic_objectives_flag_taken[128];
	char topic_objectives_flag_captured[128];
	char topic_objectives_flag_returned[128];
	char topic_objectives_flag_auto_returned[128];

	/* Optional per-session-type overrides */
	char topic_sessions_client_join[128];
	char topic_sessions_client_disconnect[128];
	char topic_sessions_client_chat[128];

	/* Dynamic bot spawn consumer settings */
	int   spawn_enabled;
	char  spawn_topic[128];
	int   spawn_max_bots;
	float spawn_default_skill;
	int   spawn_from_earliest;
	int   spawn_max_age_seconds;

	char loaded_config_path[512];
} g_kafka_runtime_cfg_t;

#define KAFKA_SPAWN_MAX_NAME 16
#define KAFKA_SPAWN_HARD_CAP 8
#define KAFKA_SPAWN_DEFAULT_MAX_AGE_SEC 1800

static g_kafka_runtime_cfg_t s_cfg;
#ifndef Q3_VM
static kafka_producer_t *s_kafkaProducer = NULL;
static kafka_consumer_t *s_kafkaConsumer = NULL;
#endif
static qboolean s_spawnedBotActive[MAX_CLIENTS];
static int      s_spawnedBotKickTime[MAX_CLIENTS];
static int      s_activeSpawnedBots = 0;
static int      s_totalSpawnedBots = 0;
static int      s_skippedExpiredSpawns = 0;
static int s_deathSeq = 0;
static int s_pickupSeq = 0;
static int s_matchSeq = 0;
static int s_objectiveSeq = 0;
static int s_sessionSeq = 0;
static char s_matchId[64] = {0};

/* ---------- Config file parser (key = value) ---------- */
#ifndef Q3_VM
static char *Kafka_Trim( char *s ) {
	char *end;
	while ( *s && isspace( (unsigned char)*s ) ) s++;
	if ( !*s ) return s;
	end = s + strlen( s ) - 1;
	while ( end > s && isspace( (unsigned char)*end ) ) *end-- = '\0';
	/* Strip matching surrounding quotes */
	if ( (s[0] == '"' && *end == '"') || (s[0] == '\'' && *end == '\'') ) {
		if ( end > s ) {
			*end = '\0';
			s++;
		}
	}
	return s;
}

static void Kafka_ApplyConfigKV( const char *key, const char *val ) {
	if ( !key || !key[0] ) return;

	if ( Q_stricmp( key, "enabled" ) == 0 ) {
		s_cfg.enabled = atoi( val );
	} else if ( Q_stricmp( key, "bootstrap.servers" ) == 0 || Q_stricmp( key, "broker" ) == 0 ) {
		if ( val[0] ) Q_strncpyz( s_cfg.broker, val, sizeof(s_cfg.broker) );
	} else if ( Q_stricmp( key, "security.protocol" ) == 0 ) {
		if ( val[0] ) Q_strncpyz( s_cfg.security_protocol, val, sizeof(s_cfg.security_protocol) );
	} else if ( Q_stricmp( key, "ssl.ca.location" ) == 0 || Q_stricmp( key, "ssl.ca.file" ) == 0 ) {
		Q_strncpyz( s_cfg.ssl_ca_file, val, sizeof(s_cfg.ssl_ca_file) );
	} else if ( Q_stricmp( key, "ssl.certificate.location" ) == 0 || Q_stricmp( key, "ssl.cert.file" ) == 0 ) {
		Q_strncpyz( s_cfg.ssl_cert_file, val, sizeof(s_cfg.ssl_cert_file) );
	} else if ( Q_stricmp( key, "ssl.key.location" ) == 0 || Q_stricmp( key, "ssl.key.file" ) == 0 ) {
		Q_strncpyz( s_cfg.ssl_key_file, val, sizeof(s_cfg.ssl_key_file) );
	} else if ( Q_stricmp( key, "ssl.key.password" ) == 0 ) {
		Q_strncpyz( s_cfg.ssl_key_password, val, sizeof(s_cfg.ssl_key_password) );
	} else if ( Q_stricmp( key, "ssl.insecure" ) == 0 ) {
		s_cfg.ssl_insecure = atoi( val );
	} else if ( Q_stricmp( key, "client.id" ) == 0 ) {
		if ( val[0] ) Q_strncpyz( s_cfg.client_id, val, sizeof(s_cfg.client_id) );
	} else if ( Q_stricmp( key, "timeout.ms" ) == 0 ) {
		int t = atoi( val );
		if ( t > 0 ) s_cfg.timeout_ms = t;
	} else if ( Q_stricmp( key, "deaths.enabled" ) == 0 ) {
		s_cfg.deaths_enabled = atoi( val );
	} else if ( Q_stricmp( key, "pickups.enabled" ) == 0 ) {
		s_cfg.pickups_enabled = atoi( val );
	} else if ( Q_stricmp( key, "matches.enabled" ) == 0 ) {
		s_cfg.matches_enabled = atoi( val );
	} else if ( Q_stricmp( key, "objectives.enabled" ) == 0 ) {
		s_cfg.objectives_enabled = atoi( val );
	} else if ( Q_stricmp( key, "sessions.enabled" ) == 0 ) {
		s_cfg.sessions_enabled = atoi( val );
	} else if ( Q_stricmp( key, "player.only" ) == 0 ) {
		s_cfg.player_only = atoi( val );
	} else if ( Q_stricmp( key, "log.file" ) == 0 ) {
		Q_strncpyz( s_cfg.log_file, val, sizeof(s_cfg.log_file) );
	} else if ( Q_stricmp( key, "debug" ) == 0 ) {
		s_cfg.debug = atoi( val );
	} else if ( Q_stricmp( key, "topic.deaths" ) == 0 ) {
		if ( val[0] ) Q_strncpyz( s_cfg.topic_deaths, val, sizeof(s_cfg.topic_deaths) );
	} else if ( Q_stricmp( key, "topic.pickups" ) == 0 ) {
		if ( val[0] ) Q_strncpyz( s_cfg.topic_pickups, val, sizeof(s_cfg.topic_pickups) );
	} else if ( Q_stricmp( key, "topic.matches" ) == 0 ) {
		if ( val[0] ) Q_strncpyz( s_cfg.topic_matches, val, sizeof(s_cfg.topic_matches) );
	} else if ( Q_stricmp( key, "topic.objectives" ) == 0 ) {
		if ( val[0] ) Q_strncpyz( s_cfg.topic_objectives, val, sizeof(s_cfg.topic_objectives) );
	} else if ( Q_stricmp( key, "topic.sessions" ) == 0 ) {
		if ( val[0] ) Q_strncpyz( s_cfg.topic_sessions, val, sizeof(s_cfg.topic_sessions) );
	} else if ( Q_stricmp( key, "topic.matches.match_start" ) == 0 ) {
		Q_strncpyz( s_cfg.topic_matches_start, val, sizeof(s_cfg.topic_matches_start) );
	} else if ( Q_stricmp( key, "topic.matches.match_end" ) == 0 ) {
		Q_strncpyz( s_cfg.topic_matches_end, val, sizeof(s_cfg.topic_matches_end) );
	} else if ( Q_stricmp( key, "topic.objectives.flag_taken" ) == 0 ) {
		Q_strncpyz( s_cfg.topic_objectives_flag_taken, val, sizeof(s_cfg.topic_objectives_flag_taken) );
	} else if ( Q_stricmp( key, "topic.objectives.flag_captured" ) == 0 ) {
		Q_strncpyz( s_cfg.topic_objectives_flag_captured, val, sizeof(s_cfg.topic_objectives_flag_captured) );
	} else if ( Q_stricmp( key, "topic.objectives.flag_returned" ) == 0 ) {
		Q_strncpyz( s_cfg.topic_objectives_flag_returned, val, sizeof(s_cfg.topic_objectives_flag_returned) );
	} else if ( Q_stricmp( key, "topic.objectives.flag_auto_returned" ) == 0 ) {
		Q_strncpyz( s_cfg.topic_objectives_flag_auto_returned, val, sizeof(s_cfg.topic_objectives_flag_auto_returned) );
	} else if ( Q_stricmp( key, "topic.sessions.client_join" ) == 0 ) {
		Q_strncpyz( s_cfg.topic_sessions_client_join, val, sizeof(s_cfg.topic_sessions_client_join) );
	} else if ( Q_stricmp( key, "topic.sessions.client_disconnect" ) == 0 ) {
		Q_strncpyz( s_cfg.topic_sessions_client_disconnect, val, sizeof(s_cfg.topic_sessions_client_disconnect) );
	} else if ( Q_stricmp( key, "topic.sessions.client_chat" ) == 0 ) {
		Q_strncpyz( s_cfg.topic_sessions_client_chat, val, sizeof(s_cfg.topic_sessions_client_chat) );
	} else if ( Q_stricmp( key, "topic.deaths.player_kill" ) == 0 ) {
		Q_strncpyz( s_cfg.topic_deaths_player_kill, val, sizeof(s_cfg.topic_deaths_player_kill) );
	} else if ( Q_stricmp( key, "topic.deaths.player_death" ) == 0 ) {
		Q_strncpyz( s_cfg.topic_deaths_player_death, val, sizeof(s_cfg.topic_deaths_player_death) );
	} else if ( Q_stricmp( key, "topic.deaths.player_suicide" ) == 0 ) {
		Q_strncpyz( s_cfg.topic_deaths_player_suicide, val, sizeof(s_cfg.topic_deaths_player_suicide) );
	} else if ( Q_stricmp( key, "topic.deaths.bot_kill" ) == 0 ) {
		Q_strncpyz( s_cfg.topic_deaths_bot_kill, val, sizeof(s_cfg.topic_deaths_bot_kill) );
	} else if ( Q_stricmp( key, "topic.deaths.bot_suicide" ) == 0 ) {
		Q_strncpyz( s_cfg.topic_deaths_bot_suicide, val, sizeof(s_cfg.topic_deaths_bot_suicide) );
	} else if ( Q_stricmp( key, "topic.deaths.bot_world_death" ) == 0 ) {
		Q_strncpyz( s_cfg.topic_deaths_bot_world_death, val, sizeof(s_cfg.topic_deaths_bot_world_death) );
	} else if ( Q_stricmp( key, "topic.pickups.weapon" ) == 0 ) {
		Q_strncpyz( s_cfg.topic_pickups_weapon, val, sizeof(s_cfg.topic_pickups_weapon) );
	} else if ( Q_stricmp( key, "topic.pickups.ammo" ) == 0 ) {
		Q_strncpyz( s_cfg.topic_pickups_ammo, val, sizeof(s_cfg.topic_pickups_ammo) );
	} else if ( Q_stricmp( key, "topic.pickups.health" ) == 0 ) {
		Q_strncpyz( s_cfg.topic_pickups_health, val, sizeof(s_cfg.topic_pickups_health) );
	} else if ( Q_stricmp( key, "topic.pickups.armor" ) == 0 ) {
		Q_strncpyz( s_cfg.topic_pickups_armor, val, sizeof(s_cfg.topic_pickups_armor) );
	} else if ( Q_stricmp( key, "topic.pickups.powerup" ) == 0 ) {
		Q_strncpyz( s_cfg.topic_pickups_powerup, val, sizeof(s_cfg.topic_pickups_powerup) );
	} else if ( Q_stricmp( key, "topic.pickups.holdable" ) == 0 ) {
		Q_strncpyz( s_cfg.topic_pickups_holdable, val, sizeof(s_cfg.topic_pickups_holdable) );
	} else if ( Q_stricmp( key, "topic.pickups.team_flag" ) == 0 ) {
		Q_strncpyz( s_cfg.topic_pickups_team_flag, val, sizeof(s_cfg.topic_pickups_team_flag) );
	} else if ( Q_stricmp( key, "spawn.enabled" ) == 0 ) {
		s_cfg.spawn_enabled = atoi( val );
	} else if ( Q_stricmp( key, "spawn.topic" ) == 0 ) {
		if ( val[0] ) Q_strncpyz( s_cfg.spawn_topic, val, sizeof(s_cfg.spawn_topic) );
	} else if ( Q_stricmp( key, "spawn.max_bots" ) == 0 ) {
		s_cfg.spawn_max_bots = atoi( val );
	} else if ( Q_stricmp( key, "spawn.default_skill" ) == 0 ) {
		s_cfg.spawn_default_skill = (float)atof( val );
	} else if ( Q_stricmp( key, "spawn.offset.reset" ) == 0 ) {
		s_cfg.spawn_from_earliest = ( Q_stricmp( val, "latest" ) == 0 ) ? 0 : 1;
	} else if ( Q_stricmp( key, "spawn.max_age_seconds" ) == 0 ) {
		s_cfg.spawn_max_age_seconds = atoi( val );
	}
}

static qboolean Kafka_ParseExternalFile( const char *path ) {
	FILE *fp;
	char line[1024];

	if ( !path || !path[0] ) return qfalse;
	fp = fopen( path, "r" );
	if ( !fp ) return qfalse;

	while ( fgets( line, sizeof(line), fp ) ) {
		char *p = line;
		char *eq;
		char *k, *v;

		while ( *p && isspace( (unsigned char)*p ) ) p++;
		if ( !*p || *p == '#' || (p[0] == '/' && p[1] == '/') ) continue;

		eq = strchr( p, '=' );
		if ( !eq ) continue;
		*eq = '\0';
		k = Kafka_Trim( p );
		v = Kafka_Trim( eq + 1 );
		Kafka_ApplyConfigKV( k, v );
	}

	fclose( fp );
	Q_strncpyz( s_cfg.loaded_config_path, path, sizeof(s_cfg.loaded_config_path) );
	return qtrue;
}
#endif

static void Kafka_LoadConfig( void ) {
	memset( &s_cfg, 0, sizeof(s_cfg) );

	/* 1. Seed defaults from CVars */
	s_cfg.enabled = g_kafkaEnabled.integer;
	Q_strncpyz( s_cfg.broker, g_kafkaBroker.string[0] ? g_kafkaBroker.string : "127.0.0.1:9092", sizeof(s_cfg.broker) );
	Q_strncpyz( s_cfg.security_protocol, g_kafkaSecurityProtocol.string[0] ? g_kafkaSecurityProtocol.string : "PLAINTEXT", sizeof(s_cfg.security_protocol) );
	Q_strncpyz( s_cfg.ssl_ca_file, g_kafkaSslCaFile.string, sizeof(s_cfg.ssl_ca_file) );
	Q_strncpyz( s_cfg.ssl_cert_file, g_kafkaSslCertFile.string, sizeof(s_cfg.ssl_cert_file) );
	Q_strncpyz( s_cfg.ssl_key_file, g_kafkaSslKeyFile.string, sizeof(s_cfg.ssl_key_file) );
	Q_strncpyz( s_cfg.ssl_key_password, g_kafkaSslKeyPassword.string, sizeof(s_cfg.ssl_key_password) );
	s_cfg.ssl_insecure = g_kafkaSslInsecure.integer;
	Q_strncpyz( s_cfg.client_id, g_kafkaClientId.string[0] ? g_kafkaClientId.string : "quake3-kafka-mod", sizeof(s_cfg.client_id) );
	s_cfg.timeout_ms = g_kafkaTimeoutMs.integer > 0 ? g_kafkaTimeoutMs.integer : 5000;

	s_cfg.deaths_enabled = g_kafkaDeathsEnabled.integer;
	s_cfg.pickups_enabled = g_kafkaPickupsEnabled.integer;
	s_cfg.matches_enabled = g_kafkaMatchesEnabled.integer;
	s_cfg.objectives_enabled = g_kafkaObjectivesEnabled.integer;
	s_cfg.sessions_enabled = g_kafkaSessionsEnabled.integer;
	s_cfg.player_only = g_kafkaPlayerOnly.integer;
	Q_strncpyz( s_cfg.log_file, g_kafkaLogFile.string, sizeof(s_cfg.log_file) );
	s_cfg.debug = g_kafkaDebug.integer;

	Q_strncpyz( s_cfg.topic_deaths, g_kafkaDeathTopic.string[0] ? g_kafkaDeathTopic.string : "quake3-deaths", sizeof(s_cfg.topic_deaths) );
	Q_strncpyz( s_cfg.topic_pickups, g_kafkaPickupTopic.string[0] ? g_kafkaPickupTopic.string : "quake3-pickups", sizeof(s_cfg.topic_pickups) );
	Q_strncpyz( s_cfg.topic_matches, g_kafkaMatchTopic.string[0] ? g_kafkaMatchTopic.string : "quake3-matches", sizeof(s_cfg.topic_matches) );
	Q_strncpyz( s_cfg.topic_objectives, g_kafkaObjectiveTopic.string[0] ? g_kafkaObjectiveTopic.string : "quake3-objectives", sizeof(s_cfg.topic_objectives) );
	Q_strncpyz( s_cfg.topic_sessions, g_kafkaSessionTopic.string[0] ? g_kafkaSessionTopic.string : "quake3-sessions", sizeof(s_cfg.topic_sessions) );

	s_cfg.spawn_enabled = g_kafkaSpawnEnabled.integer;
	Q_strncpyz( s_cfg.spawn_topic, g_kafkaSpawnTopic.string[0] ? g_kafkaSpawnTopic.string : "spawn", sizeof(s_cfg.spawn_topic) );
	s_cfg.spawn_max_bots = g_kafkaSpawnMaxBots.integer > 0 ? g_kafkaSpawnMaxBots.integer : KAFKA_SPAWN_HARD_CAP;
	s_cfg.spawn_default_skill = g_kafkaSpawnDefaultSkill.value > 0 ? g_kafkaSpawnDefaultSkill.value : 2.0f;
	s_cfg.spawn_from_earliest = ( Q_stricmp( g_kafkaSpawnOffsetReset.string, "latest" ) == 0 ) ? 0 : 1;
	s_cfg.spawn_max_age_seconds = g_kafkaSpawnMaxAgeSeconds.string[0] ? g_kafkaSpawnMaxAgeSeconds.integer : KAFKA_SPAWN_DEFAULT_MAX_AGE_SEC;

	/* 2. Load external config file if present */
#ifndef Q3_VM
	if ( g_kafkaConfigFile.string[0] ) {
		if ( Kafka_ParseExternalFile( g_kafkaConfigFile.string ) ) {
			G_Printf( "[KafkaMod] Loaded external config: %s\n", s_cfg.loaded_config_path );
		} else {
			G_Printf( "[KafkaMod] External config '%s' not found; using CVars/defaults\n", g_kafkaConfigFile.string );
		}
	}
#endif

	/* Guarantee non-empty fallback topics and enforce spawn cap (1..8) */
	if ( !s_cfg.topic_deaths[0] ) Q_strncpyz( s_cfg.topic_deaths, "quake3-deaths", sizeof(s_cfg.topic_deaths) );
	if ( !s_cfg.topic_pickups[0] ) Q_strncpyz( s_cfg.topic_pickups, "quake3-pickups", sizeof(s_cfg.topic_pickups) );
	if ( !s_cfg.topic_matches[0] ) Q_strncpyz( s_cfg.topic_matches, "quake3-matches", sizeof(s_cfg.topic_matches) );
	if ( !s_cfg.topic_objectives[0] ) Q_strncpyz( s_cfg.topic_objectives, "quake3-objectives", sizeof(s_cfg.topic_objectives) );
	if ( !s_cfg.topic_sessions[0] ) Q_strncpyz( s_cfg.topic_sessions, "quake3-sessions", sizeof(s_cfg.topic_sessions) );
	if ( !s_cfg.spawn_topic[0] ) Q_strncpyz( s_cfg.spawn_topic, "spawn", sizeof(s_cfg.spawn_topic) );
	if ( s_cfg.spawn_max_bots < 1 ) s_cfg.spawn_max_bots = 1;
	if ( s_cfg.spawn_max_bots > KAFKA_SPAWN_HARD_CAP ) s_cfg.spawn_max_bots = KAFKA_SPAWN_HARD_CAP;
	if ( s_cfg.spawn_default_skill < 1.0f || s_cfg.spawn_default_skill > 5.0f ) s_cfg.spawn_default_skill = 2.0f;
}

static const char *Kafka_ResolveDeathTopic( const char *eventType ) {
	if ( Q_stricmp( eventType, "player_kill" ) == 0 && s_cfg.topic_deaths_player_kill[0] )
		return s_cfg.topic_deaths_player_kill;
	if ( Q_stricmp( eventType, "player_death" ) == 0 && s_cfg.topic_deaths_player_death[0] )
		return s_cfg.topic_deaths_player_death;
	if ( Q_stricmp( eventType, "player_suicide" ) == 0 && s_cfg.topic_deaths_player_suicide[0] )
		return s_cfg.topic_deaths_player_suicide;
	if ( Q_stricmp( eventType, "bot_kill" ) == 0 && s_cfg.topic_deaths_bot_kill[0] )
		return s_cfg.topic_deaths_bot_kill;
	if ( Q_stricmp( eventType, "bot_suicide" ) == 0 && s_cfg.topic_deaths_bot_suicide[0] )
		return s_cfg.topic_deaths_bot_suicide;
	if ( Q_stricmp( eventType, "bot_world_death" ) == 0 && s_cfg.topic_deaths_bot_world_death[0] )
		return s_cfg.topic_deaths_bot_world_death;
	return s_cfg.topic_deaths;
}

static const char *Kafka_ResolvePickupTopic( itemType_t giType ) {
	switch ( giType ) {
	case IT_WEAPON:
		if ( s_cfg.topic_pickups_weapon[0] ) return s_cfg.topic_pickups_weapon;
		break;
	case IT_AMMO:
		if ( s_cfg.topic_pickups_ammo[0] ) return s_cfg.topic_pickups_ammo;
		break;
	case IT_HEALTH:
		if ( s_cfg.topic_pickups_health[0] ) return s_cfg.topic_pickups_health;
		break;
	case IT_ARMOR:
		if ( s_cfg.topic_pickups_armor[0] ) return s_cfg.topic_pickups_armor;
		break;
	case IT_POWERUP:
		if ( s_cfg.topic_pickups_powerup[0] ) return s_cfg.topic_pickups_powerup;
		break;
	case IT_HOLDABLE:
		if ( s_cfg.topic_pickups_holdable[0] ) return s_cfg.topic_pickups_holdable;
		break;
	case IT_TEAM:
		if ( s_cfg.topic_pickups_team_flag[0] ) return s_cfg.topic_pickups_team_flag;
		break;
	default:
		break;
	}
	return s_cfg.topic_pickups;
}

static const char *Kafka_ResolveMatchTopic( const char *eventType ) {
	if ( Q_stricmp( eventType, "match_start" ) == 0 && s_cfg.topic_matches_start[0] )
		return s_cfg.topic_matches_start;
	if ( Q_stricmp( eventType, "match_end" ) == 0 && s_cfg.topic_matches_end[0] )
		return s_cfg.topic_matches_end;
	return s_cfg.topic_matches;
}

static const char *Kafka_ResolveObjectiveTopic( const char *objType ) {
	if ( Q_stricmp( objType, "flag_taken" ) == 0 && s_cfg.topic_objectives_flag_taken[0] )
		return s_cfg.topic_objectives_flag_taken;
	if ( Q_stricmp( objType, "flag_captured" ) == 0 && s_cfg.topic_objectives_flag_captured[0] )
		return s_cfg.topic_objectives_flag_captured;
	if ( Q_stricmp( objType, "flag_returned" ) == 0 && s_cfg.topic_objectives_flag_returned[0] )
		return s_cfg.topic_objectives_flag_returned;
	if ( Q_stricmp( objType, "flag_auto_returned" ) == 0 && s_cfg.topic_objectives_flag_auto_returned[0] )
		return s_cfg.topic_objectives_flag_auto_returned;
	return s_cfg.topic_objectives;
}

static const char *Kafka_ResolveSessionTopic( const char *eventType ) {
	if ( Q_stricmp( eventType, "client_join" ) == 0 && s_cfg.topic_sessions_client_join[0] )
		return s_cfg.topic_sessions_client_join;
	if ( Q_stricmp( eventType, "client_disconnect" ) == 0 && s_cfg.topic_sessions_client_disconnect[0] )
		return s_cfg.topic_sessions_client_disconnect;
	if ( Q_stricmp( eventType, "client_chat" ) == 0 && s_cfg.topic_sessions_client_chat[0] )
		return s_cfg.topic_sessions_client_chat;
	return s_cfg.topic_sessions;
}

/* ---------- JSON escaping & Q3 string helpers ---------- */
static void Kafka_JsonEscape( const char *in, char *out, int outSize ) {
	int o = 0;
	const unsigned char *p = (const unsigned char *)(in ? in : "");

	if ( outSize <= 0 ) return;
	while ( *p && o < outSize - 7 ) {
		unsigned char c = *p++;
		if ( c == '"' )       { out[o++] = '\\'; out[o++] = '"'; }
		else if ( c == '\\' ) { out[o++] = '\\'; out[o++] = '\\'; }
		else if ( c == '\b' ) { out[o++] = '\\'; out[o++] = 'b'; }
		else if ( c == '\f' ) { out[o++] = '\\'; out[o++] = 'f'; }
		else if ( c == '\n' ) { out[o++] = '\\'; out[o++] = 'n'; }
		else if ( c == '\r' ) { out[o++] = '\\'; out[o++] = 'r'; }
		else if ( c == '\t' ) { out[o++] = '\\'; out[o++] = 't'; }
		else if ( c < 0x20 || c >= 0x7F ) { out[o++] = ' '; }
		else { out[o++] = (char)c; }
	}
	out[o] = '\0';
}

static void Kafka_CleanName( const char *in, char *out, int outSize ) {
	int o = 0;
	const char *p = in ? in : "";

	if ( outSize <= 0 ) return;
	while ( *p && o < outSize - 1 ) {
		if ( p[0] == Q_COLOR_ESCAPE && p[1] && p[1] != Q_COLOR_ESCAPE ) {
			p += 2;
			continue;
		}
		out[o++] = *p++;
	}
	out[o] = '\0';
}

/* ---------- Human-readable lookup tables ---------- */
static const char *Kafka_ModName( int mod ) {
	switch ( mod ) {
	case MOD_UNKNOWN:        return "MOD_UNKNOWN";
	case MOD_SHOTGUN:        return "MOD_SHOTGUN";
	case MOD_GAUNTLET:       return "MOD_GAUNTLET";
	case MOD_MACHINEGUN:     return "MOD_MACHINEGUN";
	case MOD_GRENADE:        return "MOD_GRENADE";
	case MOD_GRENADE_SPLASH: return "MOD_GRENADE_SPLASH";
	case MOD_ROCKET:         return "MOD_ROCKET";
	case MOD_ROCKET_SPLASH:  return "MOD_ROCKET_SPLASH";
	case MOD_PLASMA:         return "MOD_PLASMA";
	case MOD_PLASMA_SPLASH:  return "MOD_PLASMA_SPLASH";
	case MOD_RAILGUN:        return "MOD_RAILGUN";
	case MOD_LIGHTNING:      return "MOD_LIGHTNING";
	case MOD_BFG:            return "MOD_BFG";
	case MOD_BFG_SPLASH:     return "MOD_BFG_SPLASH";
	case MOD_WATER:          return "MOD_WATER";
	case MOD_SLIME:          return "MOD_SLIME";
	case MOD_LAVA:           return "MOD_LAVA";
	case MOD_CRUSH:          return "MOD_CRUSH";
	case MOD_TELEFRAG:       return "MOD_TELEFRAG";
	case MOD_FALLING:        return "MOD_FALLING";
	case MOD_SUICIDE:        return "MOD_SUICIDE";
	case MOD_TARGET_LASER:   return "MOD_TARGET_LASER";
	case MOD_TRIGGER_HURT:   return "MOD_TRIGGER_HURT";
	case MOD_GRAPPLE:        return "MOD_GRAPPLE";
	default:                 return "MOD_UNKNOWN";
	}
}

static const char *Kafka_WeaponFromMod( int mod, qboolean *isSplash ) {
	*isSplash = qfalse;
	switch ( mod ) {
	case MOD_SHOTGUN:        return "Shotgun";
	case MOD_GAUNTLET:       return "Gauntlet";
	case MOD_MACHINEGUN:     return "Machinegun";
	case MOD_GRENADE:        return "Grenade Launcher";
	case MOD_GRENADE_SPLASH: *isSplash = qtrue; return "Grenade Launcher";
	case MOD_ROCKET:         return "Rocket Launcher";
	case MOD_ROCKET_SPLASH:  *isSplash = qtrue; return "Rocket Launcher";
	case MOD_PLASMA:         return "Plasma Gun";
	case MOD_PLASMA_SPLASH:  *isSplash = qtrue; return "Plasma Gun";
	case MOD_RAILGUN:        return "Railgun";
	case MOD_LIGHTNING:      return "Lightning Gun";
	case MOD_BFG:            return "BFG10K";
	case MOD_BFG_SPLASH:     *isSplash = qtrue; return "BFG10K";
	case MOD_WATER:          return "Drowning";
	case MOD_SLIME:          return "Slime";
	case MOD_LAVA:           return "Lava";
	case MOD_CRUSH:          return "Crush";
	case MOD_TELEFRAG:       return "Telefrag";
	case MOD_FALLING:        return "Falling";
	case MOD_SUICIDE:        return "Suicide";
	case MOD_TARGET_LASER:   return "Target Laser";
	case MOD_TRIGGER_HURT:   return "Hazard/Void";
	case MOD_GRAPPLE:        return "Grappling Hook";
	default:                 return "Unknown";
	}
}

static const char *Kafka_WeaponName( int weapon ) {
	switch ( weapon ) {
	case WP_GAUNTLET:         return "Gauntlet";
	case WP_MACHINEGUN:       return "Machinegun";
	case WP_SHOTGUN:          return "Shotgun";
	case WP_GRENADE_LAUNCHER: return "Grenade Launcher";
	case WP_ROCKET_LAUNCHER:  return "Rocket Launcher";
	case WP_LIGHTNING:        return "Lightning Gun";
	case WP_RAILGUN:          return "Railgun";
	case WP_PLASMAGUN:        return "Plasma Gun";
	case WP_BFG:              return "BFG10K";
	case WP_GRAPPLING_HOOK:   return "Grappling Hook";
	default:                  return "None";
	}
}

static const char *Kafka_ItemCategory( itemType_t t ) {
	switch ( t ) {
	case IT_WEAPON:   return "weapon";
	case IT_AMMO:     return "ammo";
	case IT_ARMOR:    return "armor";
	case IT_HEALTH:   return "health";
	case IT_POWERUP:  return "powerup";
	case IT_HOLDABLE: return "holdable";
	case IT_TEAM:     return "team_flag";
	default:          return "other";
	}
}

static const char *Kafka_TeamName( team_t team ) {
	switch ( team ) {
	case TEAM_FREE:      return "free";
	case TEAM_RED:       return "red";
	case TEAM_BLUE:      return "blue";
	case TEAM_SPECTATOR: return "spectator";
	default:             return "unknown";
	}
}

static const char *Kafka_GametypeName( int gt ) {
	switch ( gt ) {
	case GT_FFA:           return "FFA";
	case GT_TOURNAMENT:    return "Tournament";
	case GT_SINGLE_PLAYER: return "Single Player";
	case GT_TEAM:          return "Team Deathmatch";
	case GT_CTF:           return "Capture the Flag";
	default:               return "Custom";
	}
}

static void Kafka_FormatPowerups( const gclient_t *cl, char *out, int outSize ) {
	static const struct { int idx; const char *name; } pwList[] = {
		{ PW_QUAD,        "quad" },
		{ PW_BATTLESUIT,  "battlesuit" },
		{ PW_HASTE,       "haste" },
		{ PW_INVIS,       "invisibility" },
		{ PW_REGEN,       "regeneration" },
		{ PW_FLIGHT,      "flight" },
		{ PW_REDFLAG,     "red_flag" },
		{ PW_BLUEFLAG,    "blue_flag" },
		{ PW_NEUTRALFLAG, "neutral_flag" }
	};
	int i, first = 1;
	Q_strncpyz( out, "[", outSize );
	if ( cl ) {
		for ( i = 0; i < (int)(sizeof(pwList) / sizeof(pwList[0])); i++ ) {
			if ( cl->ps.powerups[ pwList[i].idx ] > level.time ||
				 (pwList[i].idx >= PW_REDFLAG && cl->ps.powerups[ pwList[i].idx ] != 0) ) {
				if ( !first ) Q_strcat( out, outSize, "," );
				Q_strcat( out, outSize, "\"" );
				Q_strcat( out, outSize, pwList[i].name );
				Q_strcat( out, outSize, "\"" );
				first = 0;
			}
		}
	}
	Q_strcat( out, outSize, "]" );
}

static void Kafka_GetWallClock( char *isoBuf, int isoSize, long long *outEpochMs ) {
#ifndef Q3_VM
#ifdef _WIN32
	SYSTEMTIME st;
	FILETIME ft;
	ULARGE_INTEGER uli;
	long long epochMs;

	GetSystemTime( &st );
	SystemTimeToFileTime( &st, &ft );
	uli.LowPart = ft.dwLowDateTime;
	uli.HighPart = ft.dwHighDateTime;
	epochMs = (long long)((uli.QuadPart - 116444736000000000ULL) / 10000ULL);
	if ( outEpochMs ) *outEpochMs = epochMs;
	Com_sprintf( isoBuf, isoSize, "%04d-%02d-%02dT%02d:%02d:%02d.%03dZ",
		st.wYear, st.wMonth, st.wDay, st.wHour, st.wMinute, st.wSecond, st.wMilliseconds );
#else
	struct timeval tv;
	struct tm tmUtc;
	gettimeofday( &tv, NULL );
	gmtime_r( &tv.tv_sec, &tmUtc );
	if ( outEpochMs ) *outEpochMs = (long long)tv.tv_sec * 1000LL + (long long)(tv.tv_usec / 1000);
	Com_sprintf( isoBuf, isoSize, "%04d-%02d-%02dT%02d:%02d:%02d.%03dZ",
		tmUtc.tm_year + 1900, tmUtc.tm_mon + 1, tmUtc.tm_mday,
		tmUtc.tm_hour, tmUtc.tm_min, tmUtc.tm_sec, (int)(tv.tv_usec / 1000) );
#endif
#else
	qtime_t qt;
	trap_RealTime( &qt );
	if ( outEpochMs ) *outEpochMs = (long long)level.time;
	Com_sprintf( isoBuf, isoSize, "%04d-%02d-%02dT%02d:%02d:%02dZ",
		qt.tm_year + 1900, qt.tm_mon + 1, qt.tm_mday,
		qt.tm_hour, qt.tm_min, qt.tm_sec );
#endif
}

static void Kafka_AppendLocalJsonl( const char *jsonLine ) {
	fileHandle_t f;
	if ( !s_cfg.log_file[0] ) return;
	trap_FS_FOpenFile( s_cfg.log_file, &f, FS_APPEND_SYNC );
	if ( f ) {
		trap_FS_Write( jsonLine, (int)strlen( jsonLine ), f );
		trap_FS_Write( "\n", 1, f );
		trap_FS_FCloseFile( f );
	}
}

static int Kafka_UseSsl( void ) {
	return ( Q_stricmp( s_cfg.security_protocol, "SSL" ) == 0 ||
	         Q_stricmp( s_cfg.security_protocol, "TLS" ) == 0 ) ? 1 : 0;
}

/* ---------- Lifecycle ---------- */
static void Kafka_StartProducer( void ) {
#ifndef Q3_VM
	kafka_config_t cfg;
	memset( &cfg, 0, sizeof(cfg) );
	cfg.broker           = s_cfg.broker;
	cfg.client_id        = s_cfg.client_id;
	cfg.use_ssl          = Kafka_UseSsl();
	cfg.ssl_ca_file      = s_cfg.ssl_ca_file;
	cfg.ssl_cert_file    = s_cfg.ssl_cert_file;
	cfg.ssl_key_file     = s_cfg.ssl_key_file;
	cfg.ssl_key_password = s_cfg.ssl_key_password;
	cfg.ssl_insecure     = s_cfg.ssl_insecure ? 1 : 0;
	cfg.timeout_ms       = s_cfg.timeout_ms > 0 ? s_cfg.timeout_ms : 5000;

	if ( s_kafkaProducer ) {
		kafka_producer_destroy( s_kafkaProducer, 1500 );
		s_kafkaProducer = NULL;
	}
	s_kafkaProducer = kafka_producer_create( &cfg );
	if ( s_kafkaProducer ) {
		G_Printf( "[KafkaMod] Producer started -> broker=%s protocol=%s defaultDeathsTopic=%s defaultPickupsTopic=%s playerOnly=%d\n",
			s_cfg.broker,
			cfg.use_ssl ? "SSL" : "PLAINTEXT",
			s_cfg.topic_deaths,
			s_cfg.topic_pickups,
			s_cfg.player_only );
	} else {
		G_Printf( "[KafkaMod] WARNING: Failed to start Kafka producer thread!\n" );
	}

	if ( s_kafkaConsumer ) {
		kafka_consumer_destroy( s_kafkaConsumer );
		s_kafkaConsumer = NULL;
	}
	if ( s_cfg.spawn_enabled ) {
		s_kafkaConsumer = kafka_consumer_create( &cfg, s_cfg.spawn_topic, s_cfg.spawn_from_earliest );
		if ( s_kafkaConsumer ) {
			kafka_consumer_set_can_fetch( s_kafkaConsumer, s_activeSpawnedBots < s_cfg.spawn_max_bots ? 1 : 0 );
			G_Printf( "[KafkaMod] Spawn consumer started -> topic=%s maxBots=%d maxAgeSec=%d offsetReset=%s\n",
				s_cfg.spawn_topic, s_cfg.spawn_max_bots, s_cfg.spawn_max_age_seconds,
				s_cfg.spawn_from_earliest ? "earliest" : "latest" );
		} else {
			G_Printf( "[KafkaMod] WARNING: Failed to start Kafka spawn consumer thread!\n" );
		}
	}
#endif
}

void G_Kafka_Init( void ) {
	char iso[40];
	long long epochMs = 0;

	s_deathSeq = 0;
	s_pickupSeq = 0;
	s_matchSeq = 0;
	s_objectiveSeq = 0;
	s_sessionSeq = 0;
	memset( s_spawnedBotActive, 0, sizeof(s_spawnedBotActive) );
	memset( s_spawnedBotKickTime, 0, sizeof(s_spawnedBotKickTime) );
	s_activeSpawnedBots = 0;
	s_totalSpawnedBots = 0;
	s_skippedExpiredSpawns = 0;
	Kafka_GetWallClock( iso, sizeof(iso), &epochMs );
	Com_sprintf( s_matchId, sizeof(s_matchId), "%lld", epochMs );

	Kafka_LoadConfig();

	if ( !s_cfg.enabled ) {
		G_Printf( "[KafkaMod] Disabled (enabled = 0)\n" );
		return;
	}

	Kafka_StartProducer();
	G_Kafka_RecordMatchStart();
}

void G_Kafka_Reconnect( void ) {
	G_Printf( "[KafkaMod] Reloading config and reconnecting producer...\n" );
	Kafka_LoadConfig();
	if ( !s_cfg.enabled ) {
		G_Kafka_Shutdown();
		G_Printf( "[KafkaMod] Disabled (enabled = 0)\n" );
		return;
	}
	Kafka_StartProducer();
}

void G_Kafka_Shutdown( void ) {
#ifndef Q3_VM
	if ( s_kafkaConsumer ) {
		kafka_consumer_stats_t cst;
		kafka_consumer_get_stats( s_kafkaConsumer, &cst );
		G_Printf( "[KafkaMod] Stopping spawn consumer (fetched=%llu spawned=%d errors=%llu)\n",
			(unsigned long long)cst.fetched, s_totalSpawnedBots, (unsigned long long)cst.errors );
		kafka_consumer_destroy( s_kafkaConsumer );
		s_kafkaConsumer = NULL;
	}
	if ( s_kafkaProducer ) {
		kafka_stats_t st;
		kafka_producer_get_stats( s_kafkaProducer, &st );
		G_Printf( "[KafkaMod] Shutting down (enqueued=%llu sent=%llu failed=%llu dropped=%llu)\n",
			(unsigned long long)st.enqueued,
			(unsigned long long)st.sent,
			(unsigned long long)st.failed,
			(unsigned long long)st.dropped );
		kafka_producer_destroy( s_kafkaProducer, 2000 );
		s_kafkaProducer = NULL;
	}
#endif
}

/* ---------- Spawn message parser (JSON or plain text) ---------- */
#ifndef Q3_VM
static void Kafka_SanitizeBotName( const char *in, char *out, int maxChars ) {
	int o = 0;
	const char *p = in ? in : "";

	while ( *p && isspace( (unsigned char)*p ) ) p++;
	while ( *p && o < maxChars ) {
		unsigned char c = (unsigned char)*p++;
		if ( c == '\r' || c == '\n' || c == '\\' || c == '"' || c == ';' ) continue;
		if ( c < 0x20 || c >= 0x7F ) continue;
		out[o++] = (char)c;
	}
	while ( o > 0 && isspace( (unsigned char)out[o - 1] ) ) o--;
	out[o] = '\0';
}

static int Kafka_ExtractJsonString( const char *json, const char *key, char *out, int outSize ) {
	char pattern[64];
	const char *p;
	int o = 0;

	Com_sprintf( pattern, sizeof(pattern), "\"%s\"", key );
	p = strstr( json, pattern );
	if ( !p ) return 0;
	p += strlen( pattern );
	while ( *p && (*p == ' ' || *p == '\t' || *p == ':' || *p == '\r' || *p == '\n') ) p++;
	if ( *p != '"' ) return 0;
	p++;
	while ( *p && *p != '"' && o < outSize - 1 ) {
		if ( *p == '\\' && p[1] ) p++;
		out[o++] = *p++;
	}
	out[o] = '\0';
	return 1;
}

static float Kafka_ExtractJsonFloat( const char *json, const char *key, float defaultVal ) {
	char pattern[64];
	const char *p;

	Com_sprintf( pattern, sizeof(pattern), "\"%s\"", key );
	p = strstr( json, pattern );
	if ( !p ) return defaultVal;
	p += strlen( pattern );
	while ( *p && (*p == ' ' || *p == '\t' || *p == ':' || *p == '"') ) p++;
	if ( (*p >= '0' && *p <= '9') || *p == '.' ) {
		return (float)atof( p );
	}
	return defaultVal;
}

static int Kafka_ParseSpawnMessage(
	const char *raw,
	char *outName, int outNameSize,
	char *outBotType, int outBotTypeSize,
	float *outSkill,
	char *outTeam, int outTeamSize )
{
	const char *p = raw;
	char nameBuf[64] = {0};

	outName[0] = '\0';
	outBotType[0] = '\0';
	outTeam[0] = '\0';
	*outSkill = s_cfg.spawn_default_skill;

	if ( !raw ) return 0;
	while ( *p && isspace( (unsigned char)*p ) ) p++;
	if ( !*p ) return 0;

	if ( *p == '{' ) {
		/* JSON payload: {"name":"CyberSarge","bot_type":"sarge","skill":3,"team":"red"} */
		Kafka_ExtractJsonString( p, "name", nameBuf, sizeof(nameBuf) );
		if ( !Kafka_ExtractJsonString( p, "bot_type", outBotType, outBotTypeSize ) ) {
			if ( !Kafka_ExtractJsonString( p, "type", outBotType, outBotTypeSize ) ) {
				Kafka_ExtractJsonString( p, "bot", outBotType, outBotTypeSize );
			}
		}
		Kafka_ExtractJsonString( p, "team", outTeam, outTeamSize );
		*outSkill = Kafka_ExtractJsonFloat( p, "skill", s_cfg.spawn_default_skill );
	} else {
		/* Plain text payload: "Name16Chars [bot_type]" or "Name16Chars,bot_type" or "Name16Chars:bot_type" */
		char copy[256];
		char *sep;
		Q_strncpyz( copy, p, sizeof(copy) );
		sep = strpbrk( copy, ",:| \t\r\n" );
		if ( sep ) {
			char *rest = sep + 1;
			*sep = '\0';
			Q_strncpyz( nameBuf, copy, sizeof(nameBuf) );
			while ( *rest && (isspace( (unsigned char)*rest ) || *rest == ',' || *rest == ':' || *rest == '|') ) rest++;
			if ( *rest ) {
				char *end = rest;
				while ( *end && !isspace( (unsigned char)*end ) && *end != ',' && *end != ':' && *end != '|' ) end++;
				*end = '\0';
				Q_strncpyz( outBotType, rest, outBotTypeSize );
			}
		} else {
			Q_strncpyz( nameBuf, copy, sizeof(nameBuf) );
		}
	}

	Kafka_SanitizeBotName( nameBuf, outName, (outNameSize - 1 < KAFKA_SPAWN_MAX_NAME) ? (outNameSize - 1) : KAFKA_SPAWN_MAX_NAME );
	return outName[0] != '\0' ? 1 : 0;
}
#endif

static void Kafka_RecordClientDisconnectEvent( int clientNum );

void G_Kafka_OnClientDisconnect( int clientNum ) {
	if ( clientNum < 0 || clientNum >= MAX_CLIENTS ) {
		return;
	}
	Kafka_RecordClientDisconnectEvent( clientNum );
	if ( s_spawnedBotActive[clientNum] ) {
		s_spawnedBotActive[clientNum] = qfalse;
		s_spawnedBotKickTime[clientNum] = 0;
		if ( s_activeSpawnedBots > 0 ) {
			s_activeSpawnedBots--;
		}
#ifndef Q3_VM
		if ( s_kafkaConsumer && s_activeSpawnedBots < s_cfg.spawn_max_bots ) {
			kafka_consumer_set_can_fetch( s_kafkaConsumer, 1 );
		}
#endif
		if ( s_cfg.debug ) {
			G_Printf( "[KafkaMod][%s] Spawned bot slot %d removed (active=%d/%d)\n",
				s_cfg.spawn_topic, clientNum, s_activeSpawnedBots, s_cfg.spawn_max_bots );
		}
	}
}

void G_Kafka_RunFrame( void ) {
#ifndef Q3_VM
	int i;

	if ( !s_cfg.enabled || !s_cfg.spawn_enabled ) {
		return;
	}

	/* 1. Drop Kafka-spawned bots that were killed (after short death-anim grace period) */
	for ( i = 0; i < MAX_CLIENTS; i++ ) {
		if ( s_spawnedBotActive[i] && s_spawnedBotKickTime[i] > 0 && level.time >= s_spawnedBotKickTime[i] ) {
			s_spawnedBotKickTime[i] = 0;
			trap_DropClient( i, "Eliminated" );
		}
	}

	if ( !s_kafkaConsumer || level.intermissiontime ) {
		return;
	}

	/* Wait briefly after map load so botlib & map entities are fully ready */
	if ( level.time - level.startTime < 500 ) {
		return;
	}

	/* 2. Enforce max_bots cap: pause Kafka reads whenever active >= max_bots */
	if ( s_activeSpawnedBots >= s_cfg.spawn_max_bots ) {
		kafka_consumer_set_can_fetch( s_kafkaConsumer, 0 );
		return;
	}

	kafka_consumer_set_can_fetch( s_kafkaConsumer, 1 );

	/* 3. Poll at most 1 spawn message per frame while below the cap */
	{
		char rawMsg[2048];
		int64_t offset = 0;
		int64_t msgTimestampMs = 0;
		if ( kafka_consumer_poll( s_kafkaConsumer, rawMsg, sizeof(rawMsg), &offset, &msgTimestampMs ) ) {
			char botName[KAFKA_SPAWN_MAX_NAME + 1];
			char botType[64];
			char team[32];
			char resolvedType[64] = {0};
			float skill = s_cfg.spawn_default_skill;

			/* Check message age against spawn.max_age_seconds (0 = disabled) */
			if ( s_cfg.spawn_max_age_seconds > 0 && msgTimestampMs > 0 ) {
				char isoNow[40];
				long long nowEpochMs = 0;
				long long ageMs;
				Kafka_GetWallClock( isoNow, sizeof(isoNow), &nowEpochMs );
				ageMs = nowEpochMs - (long long)msgTimestampMs;
				if ( ageMs > (long long)s_cfg.spawn_max_age_seconds * 1000LL ) {
					s_skippedExpiredSpawns++;
					if ( s_cfg.debug ) {
						G_Printf( "[KafkaMod][%s] Skipped expired spawn message at offset=%lld (age=%llds > maxAge=%ds)\n",
							s_cfg.spawn_topic, (long long)offset, ageMs / 1000LL, s_cfg.spawn_max_age_seconds );
					}
					return;
				}
			}

			if ( Kafka_ParseSpawnMessage( rawMsg, botName, sizeof(botName), botType, sizeof(botType), &skill, team, sizeof(team) ) ) {
				int clientNum = G_KafkaAddBot( botType, skill, team, botName, resolvedType, sizeof(resolvedType) );
				if ( clientNum >= 0 && clientNum < MAX_CLIENTS ) {
					s_spawnedBotActive[clientNum] = qtrue;
					s_spawnedBotKickTime[clientNum] = 0;
					s_activeSpawnedBots++;
					s_totalSpawnedBots++;
					if ( s_activeSpawnedBots >= s_cfg.spawn_max_bots ) {
						kafka_consumer_set_can_fetch( s_kafkaConsumer, 0 );
					}
					if ( s_cfg.debug ) {
						G_Printf( "[KafkaMod][%s] Spawned bot '%s' (type=%s%s, slot=%d, offset=%lld, active=%d/%d)\n",
							s_cfg.spawn_topic, botName, resolvedType,
							botType[0] ? "" : "/random",
							clientNum, (long long)offset,
							s_activeSpawnedBots, s_cfg.spawn_max_bots );
					}
				}
			} else if ( s_cfg.debug ) {
				G_Printf( "[KafkaMod][%s] Ignored invalid spawn message at offset=%lld\n",
					s_cfg.spawn_topic, (long long)offset );
			}
		}
	}
#endif
}

void G_Kafka_PrintStatus( void ) {
#ifndef Q3_VM
	if ( !s_kafkaProducer ) {
		G_Printf( "[KafkaMod] Producer not running (enabled=%d config=%s broker=%s protocol=%s)\n",
			s_cfg.enabled, s_cfg.loaded_config_path[0] ? s_cfg.loaded_config_path : "<cvars>",
			s_cfg.broker, s_cfg.security_protocol );
		return;
	}
	{
		kafka_stats_t st;
		char err[256] = {0};
		kafka_producer_get_stats( s_kafkaProducer, &st );
		kafka_producer_last_error( s_kafkaProducer, err, sizeof(err) );
		G_Printf( "[KafkaMod] config=%s broker=%s protocol=%s deathsTopic=%s(%d) pickupsTopic=%s(%d) playerOnly=%d enqueued=%llu sent=%llu failed=%llu dropped=%llu%s%s\n",
			s_cfg.loaded_config_path[0] ? s_cfg.loaded_config_path : "<cvars>",
			s_cfg.broker,
			Kafka_UseSsl() ? "SSL" : "PLAINTEXT",
			s_cfg.topic_deaths, s_cfg.deaths_enabled,
			s_cfg.topic_pickups, s_cfg.pickups_enabled,
			s_cfg.player_only,
			(unsigned long long)st.enqueued,
			(unsigned long long)st.sent,
			(unsigned long long)st.failed,
			(unsigned long long)st.dropped,
			err[0] ? " last_err=" : "",
			err[0] ? err : "" );
	}
	if ( s_cfg.spawn_enabled && s_kafkaConsumer ) {
		kafka_consumer_stats_t cst;
		char cerr[256] = {0};
		kafka_consumer_get_stats( s_kafkaConsumer, &cst );
		kafka_consumer_last_error( s_kafkaConsumer, cerr, sizeof(cerr) );
		G_Printf( "[KafkaMod] spawn=ON topic=%s active=%d/%d totalSpawned=%d skippedExpired=%d maxAgeSec=%d fetched=%llu nextOffset=%lld paused=%d errors=%llu%s%s\n",
			s_cfg.spawn_topic, s_activeSpawnedBots, s_cfg.spawn_max_bots, s_totalSpawnedBots,
			s_skippedExpiredSpawns, s_cfg.spawn_max_age_seconds,
			(unsigned long long)cst.fetched, (long long)cst.next_offset, cst.paused,
			(unsigned long long)cst.errors,
			cerr[0] ? " last_err=" : "",
			cerr[0] ? cerr : "" );
	} else {
		G_Printf( "[KafkaMod] spawn=OFF\n" );
	}
#else
	G_Printf( "[KafkaMod] QVM mode: deaths=%d pickups=%d logFile=%s\n", s_deathSeq, s_pickupSeq, s_cfg.log_file );
#endif
}

/* ---------- Death telemetry event ---------- */
void G_Kafka_RecordDeath(
	gentity_t *self,
	gentity_t *inflictor,
	gentity_t *attacker,
	int damage,
	int meansOfDeath,
	qboolean willGib,
	qboolean wasExcellent,
	qboolean wasHumiliation )
{
	char mapName[64], mapTitleRaw[128], mapTitleEsc[256];
	char hostNameRaw[128], hostNameEsc[256];
	char isoTime[40];
	long long epochMs = 0;

	char victimClean[64], victimNameEsc[128], victimRawEsc[128];
	char victimUserinfo[MAX_INFO_STRING], victimModelEsc[128], victimSkillEsc[32];
	char victimPowerups[256];

	char killerClean[64], killerNameEsc[128], killerRawEsc[128];
	char killerUserinfo[MAX_INFO_STRING], killerModelEsc[128], killerSkillEsc[32];
	char killerPowerups[256];

	char inflictorEsc[128];
	char matchTimeFmt[32];
	char keyBuf[128];
	char json[3900];

	qboolean victimIsBot, killerIsClient, killerIsBot = qfalse;
	qboolean isSelfKill, isWorldKill, isTeamKill = qfalse;
	qboolean playerInvolved, isSplash = qfalse, victimAirborne;
	const char *eventType, *weaponName, *modName, *targetTopic;
	int matchTimeMs, mins, secs, msRem;
	int killerClientNum = -1;
	int killerHealth = 0, killerArmor = 0, killerScore = 0, killerDeaths = 0;
	int killerImpressive = 0, killerExcellent = 0, killerGauntlet = 0;
	int killerDefend = 0, killerAssist = 0, killerCaptures = 0;
	const char *killerTeam = "world";
	const char *killerActiveWeapon = "None";
	float killerPos[3] = {0, 0, 0};
	char distanceField[64];

	if ( !s_cfg.enabled || !self || !self->client ) {
		return;
	}

	/* If this victim was spawned by the Kafka spawn extension, schedule removal so a slot opens */
	if ( s_cfg.spawn_enabled && self->s.number >= 0 && self->s.number < MAX_CLIENTS && s_spawnedBotActive[self->s.number] ) {
		s_spawnedBotKickTime[self->s.number] = level.time + 700;
	}

	if ( !s_cfg.deaths_enabled ) {
		return;
	}

	victimIsBot = (self->r.svFlags & SVF_BOT) ? qtrue : qfalse;
	killerIsClient = (attacker && attacker->client &&
		attacker->s.number >= 0 && attacker->s.number < MAX_CLIENTS) ? qtrue : qfalse;

	isWorldKill = !killerIsClient;
	isSelfKill = (killerIsClient && attacker == self) ? qtrue : qfalse;
	if ( killerIsClient ) {
		killerClientNum = attacker->s.number;
		killerIsBot = (attacker->r.svFlags & SVF_BOT) ? qtrue : qfalse;
		if ( !isSelfKill && OnSameTeam( self, attacker ) ) {
			isTeamKill = qtrue;
		}
	}

	playerInvolved = (!victimIsBot || (killerIsClient && !killerIsBot)) ? qtrue : qfalse;
	if ( s_cfg.player_only && !playerInvolved ) {
		return;
	}

	if ( !victimIsBot ) {
		eventType = isSelfKill ? "player_suicide" : "player_death";
	} else if ( killerIsClient && !killerIsBot ) {
		eventType = "player_kill";
	} else if ( isSelfKill ) {
		eventType = "bot_suicide";
	} else if ( isWorldKill ) {
		eventType = "bot_world_death";
	} else {
		eventType = "bot_kill";
	}

	targetTopic = Kafka_ResolveDeathTopic( eventType );
	s_deathSeq++;

	Kafka_GetWallClock( isoTime, sizeof(isoTime), &epochMs );
	matchTimeMs = level.time - level.startTime;
	if ( matchTimeMs < 0 ) matchTimeMs = 0;
	mins = matchTimeMs / 60000;
	secs = (matchTimeMs / 1000) % 60;
	msRem = matchTimeMs % 1000;
	Com_sprintf( matchTimeFmt, sizeof(matchTimeFmt), "%02d:%02d.%03d", mins, secs, msRem );

	trap_Cvar_VariableStringBuffer( "mapname", mapName, sizeof(mapName) );
	if ( !mapName[0] ) Q_strncpyz( mapName, "unknown", sizeof(mapName) );
	trap_GetConfigstring( CS_MESSAGE, mapTitleRaw, sizeof(mapTitleRaw) );
	Kafka_JsonEscape( mapTitleRaw, mapTitleEsc, sizeof(mapTitleEsc) );
	trap_Cvar_VariableStringBuffer( "sv_hostname", hostNameRaw, sizeof(hostNameRaw) );
	Kafka_JsonEscape( hostNameRaw, hostNameEsc, sizeof(hostNameEsc) );

	Kafka_CleanName( self->client->pers.netname, victimClean, sizeof(victimClean) );
	Kafka_JsonEscape( victimClean, victimNameEsc, sizeof(victimNameEsc) );
	Kafka_JsonEscape( self->client->pers.netname, victimRawEsc, sizeof(victimRawEsc) );
	trap_GetUserinfo( self->s.number, victimUserinfo, sizeof(victimUserinfo) );
	Kafka_JsonEscape( Info_ValueForKey( victimUserinfo, "model" ), victimModelEsc, sizeof(victimModelEsc) );
	Kafka_JsonEscape( Info_ValueForKey( victimUserinfo, "skill" ), victimSkillEsc, sizeof(victimSkillEsc) );
	Kafka_FormatPowerups( self->client, victimPowerups, sizeof(victimPowerups) );
	victimAirborne = (self->s.groundEntityNum == ENTITYNUM_NONE) ? qtrue : qfalse;

	if ( killerIsClient ) {
		vec3_t delta;
		Kafka_CleanName( attacker->client->pers.netname, killerClean, sizeof(killerClean) );
		Kafka_JsonEscape( killerClean, killerNameEsc, sizeof(killerNameEsc) );
		Kafka_JsonEscape( attacker->client->pers.netname, killerRawEsc, sizeof(killerRawEsc) );
		trap_GetUserinfo( attacker->s.number, killerUserinfo, sizeof(killerUserinfo) );
		Kafka_JsonEscape( Info_ValueForKey( killerUserinfo, "model" ), killerModelEsc, sizeof(killerModelEsc) );
		Kafka_JsonEscape( Info_ValueForKey( killerUserinfo, "skill" ), killerSkillEsc, sizeof(killerSkillEsc) );
		Kafka_FormatPowerups( attacker->client, killerPowerups, sizeof(killerPowerups) );

		killerTeam = Kafka_TeamName( attacker->client->sess.sessionTeam );
		killerHealth = attacker->health;
		killerArmor = attacker->client->ps.stats[STAT_ARMOR];
		killerActiveWeapon = Kafka_WeaponName( attacker->s.weapon );
		killerScore = attacker->client->ps.persistant[PERS_SCORE];
		killerDeaths = attacker->client->ps.persistant[PERS_KILLED];
		killerImpressive = attacker->client->ps.persistant[PERS_IMPRESSIVE_COUNT];
		killerExcellent = attacker->client->ps.persistant[PERS_EXCELLENT_COUNT];
		killerGauntlet = attacker->client->ps.persistant[PERS_GAUNTLET_FRAG_COUNT];
		killerDefend = attacker->client->ps.persistant[PERS_DEFEND_COUNT];
		killerAssist = attacker->client->ps.persistant[PERS_ASSIST_COUNT];
		killerCaptures = attacker->client->ps.persistant[PERS_CAPTURES];
		VectorCopy( attacker->r.currentOrigin, killerPos );

		VectorSubtract( self->r.currentOrigin, attacker->r.currentOrigin, delta );
		Com_sprintf( distanceField, sizeof(distanceField), "%.1f", VectorLength( delta ) );
	} else {
		Q_strncpyz( killerNameEsc, "<world>", sizeof(killerNameEsc) );
		Q_strncpyz( killerRawEsc, "<world>", sizeof(killerRawEsc) );
		killerModelEsc[0] = '\0';
		killerSkillEsc[0] = '\0';
		Q_strncpyz( killerPowerups, "[]", sizeof(killerPowerups) );
		Q_strncpyz( distanceField, "null", sizeof(distanceField) );
	}

	modName = Kafka_ModName( meansOfDeath );
	weaponName = Kafka_WeaponFromMod( meansOfDeath, &isSplash );
	Kafka_JsonEscape( (inflictor && inflictor->classname) ? inflictor->classname : "none",
		inflictorEsc, sizeof(inflictorEsc) );

	Com_sprintf( json, sizeof(json),
		"{"
		"\"schema_version\":1,"
		"\"event_category\":\"death\","
		"\"match_id\":\"%s\","
		"\"event_seq\":%d,"
		"\"event_type\":\"%s\","
		"\"player_involved\":%s,"
		"\"timestamp_utc\":\"%s\","
		"\"timestamp_ms\":%lld,"
		"\"match_time_ms\":%d,"
		"\"match_time_formatted\":\"%s\","
		"\"server_time_ms\":%d,"
		"\"map\":{\"name\":\"%s\",\"title\":\"%s\"},"
		"\"game\":{"
			"\"gametype_id\":%d,"
			"\"gametype\":\"%s\","
			"\"hostname\":\"%s\","
			"\"fraglimit\":%d,"
			"\"timelimit\":%d,"
			"\"capturelimit\":%d,"
			"\"bot_skill\":%d,"
			"\"team_scores\":{\"red\":%d,\"blue\":%d}"
		"},"
		"\"weapon\":{"
			"\"mod_id\":%d,"
			"\"mod_name\":\"%s\","
			"\"name\":\"%s\","
			"\"is_splash\":%s,"
			"\"inflictor_classname\":\"%s\""
		"},"
		"\"killer\":{"
			"\"client_num\":%d,"
			"\"name\":\"%s\","
			"\"raw_name\":\"%s\","
			"\"is_bot\":%s,"
			"\"is_world\":%s,"
			"\"team\":\"%s\","
			"\"model\":\"%s\","
			"\"bot_skill\":\"%s\","
			"\"health\":%d,"
			"\"armor\":%d,"
			"\"active_weapon\":\"%s\","
			"\"score\":%d,"
			"\"deaths\":%d,"
			"\"awards\":{\"impressive\":%d,\"excellent\":%d,\"gauntlet\":%d,\"defend\":%d,\"assist\":%d,\"captures\":%d},"
			"\"position\":{\"x\":%.1f,\"y\":%.1f,\"z\":%.1f},"
			"\"powerups\":%s"
		"},"
		"\"victim\":{"
			"\"client_num\":%d,"
			"\"name\":\"%s\","
			"\"raw_name\":\"%s\","
			"\"is_bot\":%s,"
			"\"team\":\"%s\","
			"\"model\":\"%s\","
			"\"bot_skill\":\"%s\","
			"\"held_weapon\":\"%s\","
			"\"score\":%d,"
			"\"deaths\":%d,"
			"\"position\":{\"x\":%.1f,\"y\":%.1f,\"z\":%.1f},"
			"\"velocity\":{\"x\":%.1f,\"y\":%.1f,\"z\":%.1f},"
			"\"airborne\":%s,"
			"\"powerups\":%s"
		"},"
		"\"combat\":{"
			"\"damage\":%d,"
			"\"final_health\":%d,"
			"\"gibbed\":%s,"
			"\"is_self_kill\":%s,"
			"\"is_world_kill\":%s,"
			"\"is_team_kill\":%s,"
			"\"distance_units\":%s,"
			"\"was_excellent_multikill\":%s,"
			"\"was_gauntlet_humiliation\":%s"
		"}"
		"}",
		s_matchId, s_deathSeq, eventType, playerInvolved ? "true" : "false",
		isoTime, epochMs, matchTimeMs, matchTimeFmt, level.time,
		mapName, mapTitleEsc,
		g_gametype.integer, Kafka_GametypeName( g_gametype.integer ), hostNameEsc,
		g_fraglimit.integer, g_timelimit.integer, g_capturelimit.integer,
		trap_Cvar_VariableIntegerValue( "g_spSkill" ),
		level.teamScores[TEAM_RED], level.teamScores[TEAM_BLUE],
		meansOfDeath, modName, weaponName, isSplash ? "true" : "false", inflictorEsc,
		killerClientNum, killerNameEsc, killerRawEsc,
		killerIsBot ? "true" : "false", isWorldKill ? "true" : "false",
		killerTeam, killerModelEsc, killerSkillEsc,
		killerHealth, killerArmor, killerActiveWeapon, killerScore, killerDeaths,
		killerImpressive, killerExcellent, killerGauntlet,
		killerDefend, killerAssist, killerCaptures,
		killerPos[0], killerPos[1], killerPos[2], killerPowerups,
		self->s.number, victimNameEsc, victimRawEsc,
		victimIsBot ? "true" : "false",
		Kafka_TeamName( self->client->sess.sessionTeam ),
		victimModelEsc, victimSkillEsc,
		Kafka_WeaponName( self->s.weapon ),
		self->client->ps.persistant[PERS_SCORE], self->client->ps.persistant[PERS_KILLED],
		self->r.currentOrigin[0], self->r.currentOrigin[1], self->r.currentOrigin[2],
		self->client->ps.velocity[0], self->client->ps.velocity[1], self->client->ps.velocity[2],
		victimAirborne ? "true" : "false", victimPowerups,
		damage, self->health,
		willGib ? "true" : "false", isSelfKill ? "true" : "false",
		isWorldKill ? "true" : "false", isTeamKill ? "true" : "false",
		distanceField, wasExcellent ? "true" : "false", wasHumiliation ? "true" : "false"
	);

	Com_sprintf( keyBuf, sizeof(keyBuf), "%s:%s", mapName, victimClean );

#ifndef Q3_VM
	if ( s_kafkaProducer && targetTopic && targetTopic[0] ) {
		kafka_producer_enqueue( s_kafkaProducer, targetTopic, keyBuf, json, strlen( json ), (int64_t)epochMs );
	}
#endif

	Kafka_AppendLocalJsonl( json );

	if ( s_cfg.debug ) {
		G_Printf( "[KafkaMod][%s] #%d (%s) %s killed %s with %s on %s\n",
			targetTopic, s_deathSeq, eventType,
			killerIsClient ? killerClean : "<world>",
			victimClean, weaponName, mapName );
	}
}

/* ---------- Item pickup telemetry event ---------- */
void G_Kafka_RecordPickup(
	gentity_t *itemEnt,
	gentity_t *picker,
	int respawnTime,
	int healthBefore,
	int armorBefore,
	int ammoBefore,
	qboolean hadWeaponBefore )
{
	char mapName[64], mapTitleRaw[128], mapTitleEsc[256];
	char hostNameRaw[128], hostNameEsc[256];
	char isoTime[40];
	long long epochMs = 0;

	char pickerClean[64], pickerNameEsc[128], pickerRawEsc[128];
	char pickerUserinfo[MAX_INFO_STRING], pickerModelEsc[128], pickerSkillEsc[32];
	char pickerPowerups[256];

	char itemClassEsc[128], itemNameEsc[128];
	char matchTimeFmt[32];
	char keyBuf[128];
	char json[3400];

	qboolean pickerIsBot, playerInvolved, wasDropped;
	const char *eventType, *category, *targetTopic;
	int matchTimeMs, mins, secs, msRem;
	int ammoAfter = -1;
	int itemQty;

	if ( !s_cfg.enabled || !s_cfg.pickups_enabled ) {
		return;
	}
	if ( !itemEnt || !itemEnt->item || !picker || !picker->client ) {
		return;
	}

	pickerIsBot = (picker->r.svFlags & SVF_BOT) ? qtrue : qfalse;
	playerInvolved = !pickerIsBot;
	if ( s_cfg.player_only && !playerInvolved ) {
		return;
	}

	eventType = pickerIsBot ? "bot_pickup" : "player_pickup";
	category = Kafka_ItemCategory( itemEnt->item->giType );
	targetTopic = Kafka_ResolvePickupTopic( itemEnt->item->giType );
	wasDropped = (itemEnt->flags & FL_DROPPED_ITEM) ? qtrue : qfalse;
	itemQty = itemEnt->count ? itemEnt->count : itemEnt->item->quantity;

	if ( (itemEnt->item->giType == IT_WEAPON || itemEnt->item->giType == IT_AMMO) &&
		 itemEnt->item->giTag > 0 && itemEnt->item->giTag < MAX_WEAPONS ) {
		ammoAfter = picker->client->ps.ammo[ itemEnt->item->giTag ];
	}

	s_pickupSeq++;

	Kafka_GetWallClock( isoTime, sizeof(isoTime), &epochMs );
	matchTimeMs = level.time - level.startTime;
	if ( matchTimeMs < 0 ) matchTimeMs = 0;
	mins = matchTimeMs / 60000;
	secs = (matchTimeMs / 1000) % 60;
	msRem = matchTimeMs % 1000;
	Com_sprintf( matchTimeFmt, sizeof(matchTimeFmt), "%02d:%02d.%03d", mins, secs, msRem );

	trap_Cvar_VariableStringBuffer( "mapname", mapName, sizeof(mapName) );
	if ( !mapName[0] ) Q_strncpyz( mapName, "unknown", sizeof(mapName) );
	trap_GetConfigstring( CS_MESSAGE, mapTitleRaw, sizeof(mapTitleRaw) );
	Kafka_JsonEscape( mapTitleRaw, mapTitleEsc, sizeof(mapTitleEsc) );
	trap_Cvar_VariableStringBuffer( "sv_hostname", hostNameRaw, sizeof(hostNameRaw) );
	Kafka_JsonEscape( hostNameRaw, hostNameEsc, sizeof(hostNameEsc) );

	Kafka_CleanName( picker->client->pers.netname, pickerClean, sizeof(pickerClean) );
	Kafka_JsonEscape( pickerClean, pickerNameEsc, sizeof(pickerNameEsc) );
	Kafka_JsonEscape( picker->client->pers.netname, pickerRawEsc, sizeof(pickerRawEsc) );
	trap_GetUserinfo( picker->s.number, pickerUserinfo, sizeof(pickerUserinfo) );
	Kafka_JsonEscape( Info_ValueForKey( pickerUserinfo, "model" ), pickerModelEsc, sizeof(pickerModelEsc) );
	Kafka_JsonEscape( Info_ValueForKey( pickerUserinfo, "skill" ), pickerSkillEsc, sizeof(pickerSkillEsc) );
	Kafka_FormatPowerups( picker->client, pickerPowerups, sizeof(pickerPowerups) );

	Kafka_JsonEscape( itemEnt->item->classname ? itemEnt->item->classname : "", itemClassEsc, sizeof(itemClassEsc) );
	Kafka_JsonEscape( itemEnt->item->pickup_name ? itemEnt->item->pickup_name : "", itemNameEsc, sizeof(itemNameEsc) );

	Com_sprintf( json, sizeof(json),
		"{"
		"\"schema_version\":1,"
		"\"event_category\":\"pickup\","
		"\"match_id\":\"%s\","
		"\"event_seq\":%d,"
		"\"event_type\":\"%s\","
		"\"player_involved\":%s,"
		"\"timestamp_utc\":\"%s\","
		"\"timestamp_ms\":%lld,"
		"\"match_time_ms\":%d,"
		"\"match_time_formatted\":\"%s\","
		"\"server_time_ms\":%d,"
		"\"map\":{\"name\":\"%s\",\"title\":\"%s\"},"
		"\"game\":{"
			"\"gametype_id\":%d,"
			"\"gametype\":\"%s\","
			"\"hostname\":\"%s\","
			"\"fraglimit\":%d,"
			"\"timelimit\":%d,"
			"\"capturelimit\":%d"
		"},"
		"\"player\":{"
			"\"client_num\":%d,"
			"\"name\":\"%s\","
			"\"raw_name\":\"%s\","
			"\"is_bot\":%s,"
			"\"team\":\"%s\","
			"\"model\":\"%s\","
			"\"bot_skill\":\"%s\","
			"\"health_before\":%d,"
			"\"health_after\":%d,"
			"\"armor_before\":%d,"
			"\"armor_after\":%d,"
			"\"ammo_before\":%d,"
			"\"ammo_after\":%d,"
			"\"active_weapon\":\"%s\","
			"\"score\":%d,"
			"\"deaths\":%d,"
			"\"position\":{\"x\":%.1f,\"y\":%.1f,\"z\":%.1f},"
			"\"powerups\":%s"
		"},"
		"\"item\":{"
			"\"category\":\"%s\","
			"\"classname\":\"%s\","
			"\"name\":\"%s\","
			"\"tag\":%d,"
			"\"quantity\":%d,"
			"\"was_dropped\":%s,"
			"\"already_owned\":%s,"
			"\"respawn_seconds\":%d,"
			"\"position\":{\"x\":%.1f,\"y\":%.1f,\"z\":%.1f}"
		"}"
		"}",
		s_matchId, s_pickupSeq, eventType, playerInvolved ? "true" : "false",
		isoTime, epochMs, matchTimeMs, matchTimeFmt, level.time,
		mapName, mapTitleEsc,
		g_gametype.integer, Kafka_GametypeName( g_gametype.integer ), hostNameEsc,
		g_fraglimit.integer, g_timelimit.integer, g_capturelimit.integer,
		picker->s.number, pickerNameEsc, pickerRawEsc,
		pickerIsBot ? "true" : "false",
		Kafka_TeamName( picker->client->sess.sessionTeam ),
		pickerModelEsc, pickerSkillEsc,
		healthBefore, picker->health,
		armorBefore, picker->client->ps.stats[STAT_ARMOR],
		ammoBefore, ammoAfter,
		Kafka_WeaponName( picker->s.weapon ),
		picker->client->ps.persistant[PERS_SCORE], picker->client->ps.persistant[PERS_KILLED],
		picker->r.currentOrigin[0], picker->r.currentOrigin[1], picker->r.currentOrigin[2],
		pickerPowerups,
		category, itemClassEsc, itemNameEsc,
		itemEnt->item->giTag, itemQty,
		wasDropped ? "true" : "false",
		hadWeaponBefore ? "true" : "false",
		respawnTime,
		itemEnt->r.currentOrigin[0], itemEnt->r.currentOrigin[1], itemEnt->r.currentOrigin[2]
	);

	Com_sprintf( keyBuf, sizeof(keyBuf), "%s:%s", mapName, pickerClean );

#ifndef Q3_VM
	if ( s_kafkaProducer && targetTopic && targetTopic[0] ) {
		kafka_producer_enqueue( s_kafkaProducer, targetTopic, keyBuf, json, strlen( json ), (int64_t)epochMs );
	}
#endif

	Kafka_AppendLocalJsonl( json );

	if ( s_cfg.debug ) {
		G_Printf( "[KafkaMod][%s] #%d (%s) %s picked up %s (%s) on %s\n",
			targetTopic, s_pickupSeq, eventType,
			pickerClean, itemNameEsc, category, mapName );
	}
}

/* ---------- Match lifecycle & scoreboard events ---------- */
void G_Kafka_RecordMatchStart( void ) {
	char mapName[64], mapTitleRaw[128], mapTitleEsc[256];
	char hostNameRaw[128], hostNameEsc[256];
	char isoTime[40];
	long long epochMs = 0;
	char json[1600];
	const char *targetTopic;

	if ( !s_cfg.enabled || !s_cfg.matches_enabled ) return;

	s_matchSeq++;
	targetTopic = Kafka_ResolveMatchTopic( "match_start" );
	Kafka_GetWallClock( isoTime, sizeof(isoTime), &epochMs );

	trap_Cvar_VariableStringBuffer( "mapname", mapName, sizeof(mapName) );
	if ( !mapName[0] ) Q_strncpyz( mapName, "unknown", sizeof(mapName) );
	trap_GetConfigstring( CS_MESSAGE, mapTitleRaw, sizeof(mapTitleRaw) );
	Kafka_JsonEscape( mapTitleRaw, mapTitleEsc, sizeof(mapTitleEsc) );
	trap_Cvar_VariableStringBuffer( "sv_hostname", hostNameRaw, sizeof(hostNameRaw) );
	Kafka_JsonEscape( hostNameRaw, hostNameEsc, sizeof(hostNameEsc) );

	Com_sprintf( json, sizeof(json),
		"{"
		"\"schema_version\":1,"
		"\"event_category\":\"match\","
		"\"match_id\":\"%s\","
		"\"event_seq\":%d,"
		"\"event_type\":\"match_start\","
		"\"timestamp_utc\":\"%s\","
		"\"timestamp_ms\":%lld,"
		"\"server_time_ms\":%d,"
		"\"map\":{\"name\":\"%s\",\"title\":\"%s\"},"
		"\"game\":{"
			"\"gametype_id\":%d,"
			"\"gametype\":\"%s\","
			"\"hostname\":\"%s\","
			"\"fraglimit\":%d,"
			"\"timelimit\":%d,"
			"\"capturelimit\":%d,"
			"\"maxclients\":%d,"
			"\"bot_skill\":%d"
		"}"
		"}",
		s_matchId, s_matchSeq, isoTime, epochMs, level.time,
		mapName, mapTitleEsc,
		g_gametype.integer, Kafka_GametypeName( g_gametype.integer ), hostNameEsc,
		g_fraglimit.integer, g_timelimit.integer, g_capturelimit.integer,
		level.maxclients, trap_Cvar_VariableIntegerValue( "g_spSkill" )
	);

#ifndef Q3_VM
	if ( s_kafkaProducer && targetTopic && targetTopic[0] ) {
		kafka_producer_enqueue( s_kafkaProducer, targetTopic, mapName, json, strlen( json ), (int64_t)epochMs );
	}
#endif
	Kafka_AppendLocalJsonl( json );

	if ( s_cfg.debug ) {
		G_Printf( "[KafkaMod][%s] #%d (match_start) map=%s gametype=%s\n",
			targetTopic, s_matchSeq, mapName, Kafka_GametypeName( g_gametype.integer ) );
	}
}

void G_Kafka_RecordMatchEnd( void ) {
	char mapName[64], mapTitleRaw[128], mapTitleEsc[256];
	char hostNameRaw[128], hostNameEsc[256];
	char isoTime[40];
	long long epochMs = 0;
	char board[2600];
	char entry[320];
	char json[3900];
	const char *targetTopic;
	int i, rank = 0;
	int durationMs = level.time - level.startTime;

	if ( !s_cfg.enabled || !s_cfg.matches_enabled ) return;
	if ( durationMs < 0 ) durationMs = 0;

	s_matchSeq++;
	targetTopic = Kafka_ResolveMatchTopic( "match_end" );
	Kafka_GetWallClock( isoTime, sizeof(isoTime), &epochMs );

	trap_Cvar_VariableStringBuffer( "mapname", mapName, sizeof(mapName) );
	if ( !mapName[0] ) Q_strncpyz( mapName, "unknown", sizeof(mapName) );
	trap_GetConfigstring( CS_MESSAGE, mapTitleRaw, sizeof(mapTitleRaw) );
	Kafka_JsonEscape( mapTitleRaw, mapTitleEsc, sizeof(mapTitleEsc) );
	trap_Cvar_VariableStringBuffer( "sv_hostname", hostNameRaw, sizeof(hostNameRaw) );
	Kafka_JsonEscape( hostNameRaw, hostNameEsc, sizeof(hostNameEsc) );

	Q_strncpyz( board, "[", sizeof(board) );
	for ( i = 0; i < level.numConnectedClients; i++ ) {
		int cnum = level.sortedClients[i];
		gclient_t *cl = &level.clients[cnum];
		gentity_t *ent = &g_entities[cnum];
		char clean[64], nameEsc[128];
		int accPct = 0;

		if ( cl->pers.connected != CON_CONNECTED ) continue;
		if ( cl->accuracy_shots > 0 ) {
			accPct = (cl->accuracy_hits * 100) / cl->accuracy_shots;
		}
		Kafka_CleanName( cl->pers.netname, clean, sizeof(clean) );
		Kafka_JsonEscape( clean, nameEsc, sizeof(nameEsc) );
		rank++;

		Com_sprintf( entry, sizeof(entry),
			"%s{\"rank\":%d,\"client_num\":%d,\"name\":\"%s\",\"is_bot\":%s,\"team\":\"%s\","
			"\"score\":%d,\"deaths\":%d,\"accuracy_pct\":%d,\"captures\":%d,\"impressive\":%d,\"excellent\":%d,\"gauntlet\":%d}",
			(rank > 1) ? "," : "",
			rank, cnum, nameEsc,
			(ent->r.svFlags & SVF_BOT) ? "true" : "false",
			Kafka_TeamName( cl->sess.sessionTeam ),
			cl->ps.persistant[PERS_SCORE],
			cl->ps.persistant[PERS_KILLED],
			accPct,
			cl->ps.persistant[PERS_CAPTURES],
			cl->ps.persistant[PERS_IMPRESSIVE_COUNT],
			cl->ps.persistant[PERS_EXCELLENT_COUNT],
			cl->ps.persistant[PERS_GAUNTLET_FRAG_COUNT]
		);
		if ( strlen( board ) + strlen( entry ) + 2 < sizeof(board) ) {
			Q_strcat( board, sizeof(board), entry );
		}
	}
	Q_strcat( board, sizeof(board), "]" );

	Com_sprintf( json, sizeof(json),
		"{"
		"\"schema_version\":1,"
		"\"event_category\":\"match\","
		"\"match_id\":\"%s\","
		"\"event_seq\":%d,"
		"\"event_type\":\"match_end\","
		"\"timestamp_utc\":\"%s\","
		"\"timestamp_ms\":%lld,"
		"\"match_duration_ms\":%d,"
		"\"server_time_ms\":%d,"
		"\"map\":{\"name\":\"%s\",\"title\":\"%s\"},"
		"\"game\":{"
			"\"gametype_id\":%d,"
			"\"gametype\":\"%s\","
			"\"hostname\":\"%s\","
			"\"fraglimit\":%d,"
			"\"timelimit\":%d,"
			"\"capturelimit\":%d,"
			"\"team_scores\":{\"red\":%d,\"blue\":%d}"
		"},"
		"\"scoreboard\":%s"
		"}",
		s_matchId, s_matchSeq, isoTime, epochMs, durationMs, level.time,
		mapName, mapTitleEsc,
		g_gametype.integer, Kafka_GametypeName( g_gametype.integer ), hostNameEsc,
		g_fraglimit.integer, g_timelimit.integer, g_capturelimit.integer,
		level.teamScores[TEAM_RED], level.teamScores[TEAM_BLUE],
		board
	);

#ifndef Q3_VM
	if ( s_kafkaProducer && targetTopic && targetTopic[0] ) {
		kafka_producer_enqueue( s_kafkaProducer, targetTopic, mapName, json, strlen( json ), (int64_t)epochMs );
	}
#endif
	Kafka_AppendLocalJsonl( json );

	if ( s_cfg.debug ) {
		G_Printf( "[KafkaMod][%s] #%d (match_end) map=%s duration=%dms players=%d\n",
			targetTopic, s_matchSeq, mapName, durationMs, rank );
	}
}

/* ---------- CTF & Team Objective events ---------- */
void G_Kafka_RecordObjective( const char *objectiveType, gentity_t *actor, int flagTeam, vec3_t pos ) {
	char mapName[64], mapTitleRaw[128], mapTitleEsc[256];
	char isoTime[40];
	long long epochMs = 0;
	char actorClean[64] = "<server>", actorEsc[128] = "<server>";
	char keyBuf[128];
	char json[2048];
	const char *targetTopic;
	qboolean hasActor = (actor && actor->client) ? qtrue : qfalse;
	qboolean actorIsBot = (hasActor && (actor->r.svFlags & SVF_BOT)) ? qtrue : qfalse;
	qboolean playerInvolved = (hasActor && !actorIsBot) ? qtrue : qfalse;
	int matchTimeMs = level.time - level.startTime;

	if ( !s_cfg.enabled || !s_cfg.objectives_enabled || !objectiveType ) return;
	if ( s_cfg.player_only && !playerInvolved ) return;
	if ( matchTimeMs < 0 ) matchTimeMs = 0;

	s_objectiveSeq++;
	targetTopic = Kafka_ResolveObjectiveTopic( objectiveType );
	Kafka_GetWallClock( isoTime, sizeof(isoTime), &epochMs );

	trap_Cvar_VariableStringBuffer( "mapname", mapName, sizeof(mapName) );
	if ( !mapName[0] ) Q_strncpyz( mapName, "unknown", sizeof(mapName) );
	trap_GetConfigstring( CS_MESSAGE, mapTitleRaw, sizeof(mapTitleRaw) );
	Kafka_JsonEscape( mapTitleRaw, mapTitleEsc, sizeof(mapTitleEsc) );

	if ( hasActor ) {
		Kafka_CleanName( actor->client->pers.netname, actorClean, sizeof(actorClean) );
		Kafka_JsonEscape( actorClean, actorEsc, sizeof(actorEsc) );
	}

	Com_sprintf( json, sizeof(json),
		"{"
		"\"schema_version\":1,"
		"\"event_category\":\"objective\","
		"\"match_id\":\"%s\","
		"\"event_seq\":%d,"
		"\"event_type\":\"%s\","
		"\"player_involved\":%s,"
		"\"timestamp_utc\":\"%s\","
		"\"timestamp_ms\":%lld,"
		"\"match_time_ms\":%d,"
		"\"map\":{\"name\":\"%s\",\"title\":\"%s\"},"
		"\"game\":{\"gametype_id\":%d,\"gametype\":\"%s\",\"team_scores\":{\"red\":%d,\"blue\":%d}},"
		"\"objective\":{\"type\":\"%s\",\"flag_team\":\"%s\",\"position\":{\"x\":%.1f,\"y\":%.1f,\"z\":%.1f}},"
		"\"actor\":{\"client_num\":%d,\"name\":\"%s\",\"is_bot\":%s,\"team\":\"%s\",\"score\":%d,\"captures\":%d,\"health\":%d,\"armor\":%d}"
		"}",
		s_matchId, s_objectiveSeq, objectiveType,
		playerInvolved ? "true" : "false",
		isoTime, epochMs, matchTimeMs,
		mapName, mapTitleEsc,
		g_gametype.integer, Kafka_GametypeName( g_gametype.integer ),
		level.teamScores[TEAM_RED], level.teamScores[TEAM_BLUE],
		objectiveType, Kafka_TeamName( (team_t)flagTeam ),
		pos ? pos[0] : 0.0f, pos ? pos[1] : 0.0f, pos ? pos[2] : 0.0f,
		hasActor ? actor->s.number : -1,
		actorEsc,
		actorIsBot ? "true" : "false",
		hasActor ? Kafka_TeamName( actor->client->sess.sessionTeam ) : "none",
		hasActor ? actor->client->ps.persistant[PERS_SCORE] : 0,
		hasActor ? actor->client->ps.persistant[PERS_CAPTURES] : 0,
		hasActor ? actor->health : 0,
		hasActor ? actor->client->ps.stats[STAT_ARMOR] : 0
	);

	Com_sprintf( keyBuf, sizeof(keyBuf), "%s:%s", mapName, actorClean );

#ifndef Q3_VM
	if ( s_kafkaProducer && targetTopic && targetTopic[0] ) {
		kafka_producer_enqueue( s_kafkaProducer, targetTopic, keyBuf, json, strlen( json ), (int64_t)epochMs );
	}
#endif
	Kafka_AppendLocalJsonl( json );

	if ( s_cfg.debug ) {
		G_Printf( "[KafkaMod][%s] #%d (%s) actor=%s flag=%s on %s\n",
			targetTopic, s_objectiveSeq, objectiveType, actorClean, Kafka_TeamName( (team_t)flagTeam ), mapName );
	}
}

/* ---------- Player session & chat events ---------- */
void G_Kafka_RecordClientJoin( int clientNum ) {
	gentity_t *ent;
	gclient_t *cl;
	char mapName[64], isoTime[40];
	long long epochMs = 0;
	char clean[64], nameEsc[128], rawEsc[128];
	char userinfo[MAX_INFO_STRING], modelEsc[128], skillEsc[32];
	char keyBuf[128], json[1600];
	const char *targetTopic;
	qboolean isBot;

	if ( !s_cfg.enabled || !s_cfg.sessions_enabled ) return;
	if ( clientNum < 0 || clientNum >= MAX_CLIENTS ) return;

	ent = &g_entities[clientNum];
	cl = &level.clients[clientNum];
	if ( !ent->inuse || !cl ) return;

	isBot = (ent->r.svFlags & SVF_BOT) ? qtrue : qfalse;
	if ( s_cfg.player_only && isBot ) return;

	s_sessionSeq++;
	targetTopic = Kafka_ResolveSessionTopic( "client_join" );
	Kafka_GetWallClock( isoTime, sizeof(isoTime), &epochMs );
	trap_Cvar_VariableStringBuffer( "mapname", mapName, sizeof(mapName) );
	if ( !mapName[0] ) Q_strncpyz( mapName, "unknown", sizeof(mapName) );

	Kafka_CleanName( cl->pers.netname, clean, sizeof(clean) );
	Kafka_JsonEscape( clean, nameEsc, sizeof(nameEsc) );
	Kafka_JsonEscape( cl->pers.netname, rawEsc, sizeof(rawEsc) );
	trap_GetUserinfo( clientNum, userinfo, sizeof(userinfo) );
	Kafka_JsonEscape( Info_ValueForKey( userinfo, "model" ), modelEsc, sizeof(modelEsc) );
	Kafka_JsonEscape( Info_ValueForKey( userinfo, "skill" ), skillEsc, sizeof(skillEsc) );

	Com_sprintf( json, sizeof(json),
		"{"
		"\"schema_version\":1,"
		"\"event_category\":\"session\","
		"\"match_id\":\"%s\","
		"\"event_seq\":%d,"
		"\"event_type\":\"client_join\","
		"\"player_involved\":%s,"
		"\"timestamp_utc\":\"%s\","
		"\"timestamp_ms\":%lld,"
		"\"server_time_ms\":%d,"
		"\"map\":{\"name\":\"%s\"},"
		"\"client\":{\"client_num\":%d,\"name\":\"%s\",\"raw_name\":\"%s\",\"is_bot\":%s,\"team\":\"%s\",\"model\":\"%s\",\"bot_skill\":\"%s\"}"
		"}",
		s_matchId, s_sessionSeq,
		isBot ? "false" : "true",
		isoTime, epochMs, level.time, mapName,
		clientNum, nameEsc, rawEsc,
		isBot ? "true" : "false",
		Kafka_TeamName( cl->sess.sessionTeam ),
		modelEsc, skillEsc
	);

	Com_sprintf( keyBuf, sizeof(keyBuf), "%s:%s", mapName, clean );

#ifndef Q3_VM
	if ( s_kafkaProducer && targetTopic && targetTopic[0] ) {
		kafka_producer_enqueue( s_kafkaProducer, targetTopic, keyBuf, json, strlen( json ), (int64_t)epochMs );
	}
#endif
	Kafka_AppendLocalJsonl( json );

	if ( s_cfg.debug ) {
		G_Printf( "[KafkaMod][%s] #%d (client_join) %s (bot=%d) on %s\n",
			targetTopic, s_sessionSeq, clean, isBot, mapName );
	}
}

static void Kafka_RecordClientDisconnectEvent( int clientNum ) {
	gentity_t *ent;
	gclient_t *cl;
	char mapName[64], isoTime[40];
	long long epochMs = 0;
	char clean[64], nameEsc[128];
	char keyBuf[128], json[1600];
	const char *targetTopic;
	qboolean isBot;
	int playTimeMs, accPct = 0;

	if ( !s_cfg.enabled || !s_cfg.sessions_enabled ) return;
	if ( clientNum < 0 || clientNum >= MAX_CLIENTS ) return;

	ent = &g_entities[clientNum];
	cl = ent->client;
	if ( !cl || cl->pers.connected != CON_CONNECTED ) return;

	isBot = (ent->r.svFlags & SVF_BOT) ? qtrue : qfalse;
	if ( s_cfg.player_only && isBot ) return;

	s_sessionSeq++;
	targetTopic = Kafka_ResolveSessionTopic( "client_disconnect" );
	Kafka_GetWallClock( isoTime, sizeof(isoTime), &epochMs );
	trap_Cvar_VariableStringBuffer( "mapname", mapName, sizeof(mapName) );
	if ( !mapName[0] ) Q_strncpyz( mapName, "unknown", sizeof(mapName) );

	Kafka_CleanName( cl->pers.netname, clean, sizeof(clean) );
	Kafka_JsonEscape( clean, nameEsc, sizeof(nameEsc) );
	playTimeMs = level.time - cl->pers.enterTime;
	if ( playTimeMs < 0 ) playTimeMs = 0;
	if ( cl->accuracy_shots > 0 ) {
		accPct = (cl->accuracy_hits * 100) / cl->accuracy_shots;
	}

	Com_sprintf( json, sizeof(json),
		"{"
		"\"schema_version\":1,"
		"\"event_category\":\"session\","
		"\"match_id\":\"%s\","
		"\"event_seq\":%d,"
		"\"event_type\":\"client_disconnect\","
		"\"player_involved\":%s,"
		"\"timestamp_utc\":\"%s\","
		"\"timestamp_ms\":%lld,"
		"\"server_time_ms\":%d,"
		"\"map\":{\"name\":\"%s\"},"
		"\"client\":{\"client_num\":%d,\"name\":\"%s\",\"is_bot\":%s,\"team\":\"%s\",\"score\":%d,\"deaths\":%d,\"accuracy_pct\":%d,\"play_time_ms\":%d}"
		"}",
		s_matchId, s_sessionSeq,
		isBot ? "false" : "true",
		isoTime, epochMs, level.time, mapName,
		clientNum, nameEsc,
		isBot ? "true" : "false",
		Kafka_TeamName( cl->sess.sessionTeam ),
		cl->ps.persistant[PERS_SCORE],
		cl->ps.persistant[PERS_KILLED],
		accPct, playTimeMs
	);

	Com_sprintf( keyBuf, sizeof(keyBuf), "%s:%s", mapName, clean );

#ifndef Q3_VM
	if ( s_kafkaProducer && targetTopic && targetTopic[0] ) {
		kafka_producer_enqueue( s_kafkaProducer, targetTopic, keyBuf, json, strlen( json ), (int64_t)epochMs );
	}
#endif
	Kafka_AppendLocalJsonl( json );

	if ( s_cfg.debug ) {
		G_Printf( "[KafkaMod][%s] #%d (client_disconnect) %s score=%d deaths=%d\n",
			targetTopic, s_sessionSeq, clean, cl->ps.persistant[PERS_SCORE], cl->ps.persistant[PERS_KILLED] );
	}
}

void G_Kafka_RecordChat( gentity_t *ent, gentity_t *target, int mode, const char *chatText ) {
	char mapName[64], isoTime[40];
	long long epochMs = 0;
	char senderClean[64], senderEsc[128];
	char targetClean[64] = "", targetEsc[128] = "";
	char msgEsc[512];
	char keyBuf[128], json[1800];
	const char *targetTopic, *modeStr;
	qboolean isBot;

	if ( !s_cfg.enabled || !s_cfg.sessions_enabled ) return;
	if ( !ent || !ent->client || !chatText ) return;

	isBot = (ent->r.svFlags & SVF_BOT) ? qtrue : qfalse;
	if ( s_cfg.player_only && isBot ) return;

	s_sessionSeq++;
	targetTopic = Kafka_ResolveSessionTopic( "client_chat" );
	Kafka_GetWallClock( isoTime, sizeof(isoTime), &epochMs );
	trap_Cvar_VariableStringBuffer( "mapname", mapName, sizeof(mapName) );
	if ( !mapName[0] ) Q_strncpyz( mapName, "unknown", sizeof(mapName) );

	modeStr = (mode == SAY_TEAM) ? "team" : ((mode == SAY_TELL) ? "tell" : "all");
	Kafka_CleanName( ent->client->pers.netname, senderClean, sizeof(senderClean) );
	Kafka_JsonEscape( senderClean, senderEsc, sizeof(senderEsc) );
	if ( target && target->client ) {
		Kafka_CleanName( target->client->pers.netname, targetClean, sizeof(targetClean) );
		Kafka_JsonEscape( targetClean, targetEsc, sizeof(targetEsc) );
	}
	Kafka_JsonEscape( chatText, msgEsc, sizeof(msgEsc) );

	Com_sprintf( json, sizeof(json),
		"{"
		"\"schema_version\":1,"
		"\"event_category\":\"session\","
		"\"match_id\":\"%s\","
		"\"event_seq\":%d,"
		"\"event_type\":\"client_chat\","
		"\"player_involved\":%s,"
		"\"timestamp_utc\":\"%s\","
		"\"timestamp_ms\":%lld,"
		"\"server_time_ms\":%d,"
		"\"map\":{\"name\":\"%s\"},"
		"\"chat\":{\"mode\":\"%s\",\"sender_client_num\":%d,\"sender\":\"%s\",\"is_bot\":%s,\"recipient\":\"%s\",\"message\":\"%s\"}"
		"}",
		s_matchId, s_sessionSeq,
		isBot ? "false" : "true",
		isoTime, epochMs, level.time, mapName,
		modeStr, ent->s.number, senderEsc,
		isBot ? "true" : "false",
		targetEsc, msgEsc
	);

	Com_sprintf( keyBuf, sizeof(keyBuf), "%s:%s", mapName, senderClean );

#ifndef Q3_VM
	if ( s_kafkaProducer && targetTopic && targetTopic[0] ) {
		kafka_producer_enqueue( s_kafkaProducer, targetTopic, keyBuf, json, strlen( json ), (int64_t)epochMs );
	}
#endif
	Kafka_AppendLocalJsonl( json );

	if ( s_cfg.debug ) {
		G_Printf( "[KafkaMod][%s] #%d (client_chat/%s) %s: %s\n",
			targetTopic, s_sessionSeq, modeStr, senderClean, msgEsc );
	}
}
