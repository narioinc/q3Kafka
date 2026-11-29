#include <stdio.h>
#include <string.h>
#include <time.h>
#include "../src/kafka_wire.h"

int main(void) {
    char err[256] = {0};
    int64_t now_ms = (int64_t)time(NULL) * 1000LL;
    const char *death_payload = "{\"event_category\":\"death\",\"event_type\":\"unit_test\",\"killer\":{\"name\":\"Sarge\"},\"victim\":{\"name\":\"Ranger\"},\"weapon\":{\"name\":\"Railgun\"},\"map\":{\"name\":\"q3dm17\"}}";
    const char *pickup_payload = "{\"event_category\":\"pickup\",\"event_type\":\"unit_test\",\"player\":{\"name\":\"Sarge\"},\"item\":{\"category\":\"weapon\",\"name\":\"Rocket Launcher\"},\"map\":{\"name\":\"q3dm17\"}}";

    /* 1. PLAINTEXT multi-topic test */
    kafka_config_t plain_cfg;
    memset(&plain_cfg, 0, sizeof(plain_cfg));
    plain_cfg.broker = "127.0.0.1:9092";
    plain_cfg.client_id = "q3-unit-plain";
    plain_cfg.use_ssl = 0;
    plain_cfg.timeout_ms = 5000;

    printf("1) Testing PLAINTEXT sync produce to quake3-deaths...\n");
    if (kafka_produce_sync(&plain_cfg, "quake3-deaths", "q3dm17", death_payload, strlen(death_payload), now_ms, err, sizeof(err)) != 0) {
        fprintf(stderr, "FAIL plaintext sync: %s\n", err);
        return 1;
    }
    printf("   PASS PLAINTEXT sync!\n");

    printf("2) Testing PLAINTEXT async multi-topic produce (deaths + pickups)...\n");
    kafka_producer_t *p1 = kafka_producer_create(&plain_cfg);
    if (!p1) { fprintf(stderr, "FAIL create plain producer\n"); return 1; }
    kafka_producer_enqueue(p1, "quake3-deaths", "q3dm17", death_payload, strlen(death_payload), now_ms + 1);
    kafka_producer_enqueue(p1, "quake3-pickups", "q3dm17", pickup_payload, strlen(pickup_payload), now_ms + 2);
    kafka_producer_destroy(p1, 3000);
    printf("   PASS PLAINTEXT async multi-topic!\n");

    /* 2. SSL/TLS with CA verification test */
    kafka_config_t ssl_cfg;
    memset(&ssl_cfg, 0, sizeof(ssl_cfg));
    ssl_cfg.broker = "127.0.0.1:9094";
    ssl_cfg.client_id = "q3-unit-ssl";
    ssl_cfg.use_ssl = 1;
    ssl_cfg.ssl_ca_file = "certs/ca.crt";
    ssl_cfg.ssl_insecure = 0;
    ssl_cfg.timeout_ms = 5000;

    printf("3) Testing SSL/TLS (CA verified) sync produce to quake3-pickups...\n");
    if (kafka_produce_sync(&ssl_cfg, "quake3-pickups", "q3dm17", pickup_payload, strlen(pickup_payload), now_ms + 3, err, sizeof(err)) != 0) {
        fprintf(stderr, "FAIL SSL sync: %s\n", err);
        return 1;
    }
    printf("   PASS SSL/TLS CA-verified sync!\n");

    printf("4) Testing SSL/TLS async multi-topic produce...\n");
    kafka_producer_t *p2 = kafka_producer_create(&ssl_cfg);
    if (!p2) { fprintf(stderr, "FAIL create SSL producer\n"); return 1; }
    kafka_producer_enqueue(p2, "quake3-deaths", "q3dm17", death_payload, strlen(death_payload), now_ms + 4);
    kafka_producer_enqueue(p2, "quake3-pickups", "q3dm17", pickup_payload, strlen(pickup_payload), now_ms + 5);
    kafka_producer_destroy(p2, 3000);
    printf("   PASS SSL/TLS async multi-topic!\n");

    return 0;
}
