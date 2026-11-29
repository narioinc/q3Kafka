#ifndef G_KAFKA_H
#define G_KAFKA_H

/*
 * Quake III Arena Kafka Telemetry & Bot Spawn Mod
 *
 * Publishes structured JSON events to configurable Apache Kafka topics over
 * PLAINTEXT or SSL/TLS (deaths + item pickups), and optionally consumes a
 * "spawn" topic to dynamically spawn named bots up to a configurable cap (max 8).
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

#endif /* G_KAFKA_H */
