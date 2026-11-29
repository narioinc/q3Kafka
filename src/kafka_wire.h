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

/* ---------- Async single-partition Kafka Consumer (ListOffsets v1 + Fetch v4) ---------- */
typedef struct kafka_consumer_s kafka_consumer_t;

typedef struct {
    uint64_t fetched;
    uint64_t errors;
    int64_t  next_offset;
    int      paused;
} kafka_consumer_stats_t;

/* Create and start an async Kafka consumer for partition 0 of `topic`.
 * start_from_earliest: 1 = earliest (-2), 0 = latest (-1). */
kafka_consumer_t *kafka_consumer_create(const kafka_config_t *cfg, const char *topic, int start_from_earliest);

/* Enable (1) or pause (0) fetching new records from Kafka. */
void kafka_consumer_set_can_fetch(kafka_consumer_t *c, int can_fetch);

/* Non-blocking pop of next fetched record value. Returns 1 if a record was returned, 0 otherwise. */
int kafka_consumer_poll(kafka_consumer_t *c, char *out_val, size_t out_val_sz, int64_t *out_offset, int64_t *out_timestamp_ms);

/* Stop and destroy the consumer. */
void kafka_consumer_destroy(kafka_consumer_t *c);

/* Snapshot consumer statistics and last error. */
void kafka_consumer_get_stats(kafka_consumer_t *c, kafka_consumer_stats_t *out);
void kafka_consumer_last_error(kafka_consumer_t *c, char *buf, size_t buf_size);

#ifdef __cplusplus
}
#endif

#endif /* KAFKA_WIRE_H */
