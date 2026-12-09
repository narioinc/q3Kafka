#ifndef G_KAFKA_H
#define G_KAFKA_H

/*
 * Quake III Arena & ioquake3 Kafka Telemetry & Bot Spawn Mod (q3kafka)
 *
 * Publishes structured JSON events to configurable Apache Kafka topics over
 * PLAINTEXT or SSL/TLS:
 *   - Deaths     (topic.deaths,     default "quake3-deaths")
 *   - Pickups    (topic.pickups,    default "quake3-pickups")
 *   - Matches    (topic.matches,    default "quake3-matches")
 *   - Objectives (topic.objectives, default "quake3-objectives")
 *   - Sessions   (topic.sessions,   default "quake3-sessions")
 *
 * Optionally consumes a "spawn" topic to dynamically spawn named bots (max 8).
 */

void G_Kafka_Init( void );
void G_Kafka_Shutdown( void );
void G_Kafka_Reconnect( void );
void G_Kafka_RunFrame( void );
void G_Kafka_OnClientDisconnect( int clientNum );
void G_Kafka_PrintStatus( void );

int G_KafkaAddBot(
	const char *botType,
	float skill,
	const char *team,
	const char *altname,
	char *resolvedTypeOut,
	int resolvedTypeOutSize );

void G_Kafka_RecordDeath(
	gentity_t *self,
	gentity_t *inflictor,
	gentity_t *attacker,
	int damage,
	int meansOfDeath,
	qboolean willGib,
	qboolean wasExcellent,
	qboolean wasHumiliation );

void G_Kafka_RecordPickup(
	gentity_t *itemEnt,
	gentity_t *picker,
	int respawnTime,
	int healthBefore,
	int armorBefore,
	int ammoBefore,
	qboolean hadWeaponBefore );

void G_Kafka_RecordMatchStart( void );
void G_Kafka_RecordMatchEnd( void );

void G_Kafka_RecordObjective(
	const char *objectiveType,
	gentity_t *actor,
	int flagTeam,
	vec3_t pos );

void G_Kafka_RecordClientJoin( int clientNum );

void G_Kafka_RecordChat(
	gentity_t *ent,
	gentity_t *target,
	int mode,
	const char *chatText );

#endif /* G_KAFKA_H */
