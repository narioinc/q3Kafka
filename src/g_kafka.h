#ifndef G_KAFKA_H
#define G_KAFKA_H

/*
 * Quake III Arena Kafka Telemetry Mod
 *
 * Publishes structured JSON events to configurable Apache Kafka topics over
 * PLAINTEXT or SSL/TLS:
 *   - Deaths topic  (g_kafkaDeathTopic,  default "quake3-deaths")
 *   - Pickups topic (g_kafkaPickupTopic, default "quake3-pickups")
 */

void G_Kafka_Init( void );
void G_Kafka_Shutdown( void );
void G_Kafka_Reconnect( void );
void G_Kafka_PrintStatus( void );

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
