#ifndef KAFKA_WIRE_H
#define KAFKA_WIRE_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct kafka_producer_s kafka_producer_t;

typedef struct {
    const char *broker;            /* "host:port", default "127.0.0.1:9092" */
    const char *client_id;         /* Kafka client_id, default "quake3-kafka-mod" */
    int         use_ssl;           /* 0 = PLAINTEXT, 1 = SSL/TLS */
    const char *ssl_ca_file;       /* Optional PEM CA cert file path */
    const char *ssl_cert_file;     /* Optional client cert PEM path (mTLS) */
    const char *ssl_key_file;      /* Optional client key PEM path (mTLS) */
    const char *ssl_key_password;  /* Optional client key password */
    int         ssl_insecure;      /* 1 = skip server cert verification */
    int         timeout_ms;        /* Socket & ProduceRequest timeout (default 5000) */
} kafka_config_t;

typedef struct {
    uint64_t enqueued;
    uint64_t sent;
    uint64_t failed;
    uint64_t dropped;
} kafka_stats_t;

/* Create and start an async multi-topic Kafka producer (PLAINTEXT or SSL/TLS). */
kafka_producer_t *kafka_producer_create(const kafka_config_t *cfg);

/* Non-blocking enqueue of a message to any topic (key may be NULL). Returns 1 if queued, 0 if dropped. */
int kafka_producer_enqueue(kafka_producer_t *p, const char *topic,
                           const char *key, const char *value, size_t value_len,
                           int64_t timestamp_ms);

/* Flush pending messages (up to timeout_ms) and destroy producer. */
void kafka_producer_destroy(kafka_producer_t *p, int timeout_ms);

/* Snapshot delivery statistics. */
void kafka_producer_get_stats(kafka_producer_t *p, kafka_stats_t *out);

/* Return last error message (empty string if none). */
void kafka_producer_last_error(kafka_producer_t *p, char *buf, size_t buf_size);

/* Synchronous single-message produce helper (used by unit tests). */
int kafka_produce_sync(const kafka_config_t *cfg, const char *topic,
                       const char *key, const char *value, size_t value_len,
                       int64_t timestamp_ms, char *err_buf, size_t err_buf_size);

#ifdef __cplusplus
}
#endif

#endif /* KAFKA_WIRE_H */
