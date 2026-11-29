/*
 * kafka_wire.c - Multi-topic Apache Kafka binary protocol producer with PLAINTEXT and SSL/TLS.
 *
 * Implements ProduceRequest v3 with RecordBatch v2 (magic=2, CRC32-C Castagnoli),
 * compatible with Apache Kafka 0.11 through 4.x.
 * Supports PLAINTEXT and SSL/TLS (including custom CA and mTLS client certs via mbedTLS),
 * and runs on both Win32 (Winsock2 + Win32 threads) and POSIX (BSD sockets + pthreads).
 */

#ifdef _WIN32
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <winsock2.h>
#include <ws2tcpip.h>
#include <windows.h>
#else
#include <arpa/inet.h>
#include <errno.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <pthread.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <sys/types.h>
#include <unistd.h>
#endif

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#ifdef KAFKA_USE_MBEDTLS
#include <mbedtls/ctr_drbg.h>
#include <mbedtls/entropy.h>
#include <mbedtls/error.h>
#include <mbedtls/pk.h>
#include <mbedtls/ssl.h>
#include <mbedtls/x509_crt.h>
#endif

#include "kafka_wire.h"

#define KAFKA_QUEUE_CAPACITY   512
#define KAFKA_MAX_TOPIC_LEN    128
#define KAFKA_MAX_KEY_LEN      128
#define KAFKA_MAX_VAL_LEN      4096
#define KAFKA_FRAME_BUF_SIZE   (KAFKA_MAX_TOPIC_LEN + KAFKA_MAX_KEY_LEN + KAFKA_MAX_VAL_LEN + 512)

#ifdef _WIN32
typedef SOCKET ksock_t;
#define KSOCK_INVALID INVALID_SOCKET
#define ksock_close(s) closesocket(s)
#else
typedef int ksock_t;
#define KSOCK_INVALID (-1)
#define ksock_close(s) close(s)
#endif

typedef struct {
    char    topic[KAFKA_MAX_TOPIC_LEN];
    char    key[KAFKA_MAX_KEY_LEN];
    size_t  key_len;
    char    value[KAFKA_MAX_VAL_LEN];
    size_t  value_len;
    int64_t timestamp_ms;
} kafka_msg_t;

typedef struct {
    ksock_t sock;
    int     use_ssl;
#ifdef KAFKA_USE_MBEDTLS
    int                      tls_inited;
    mbedtls_ssl_context      ssl;
    mbedtls_ssl_config       conf;
    mbedtls_x509_crt         cacert;
    mbedtls_x509_crt         clicert;
    mbedtls_pk_context       pkey;
    mbedtls_entropy_context  entropy;
    mbedtls_ctr_drbg_context ctr_drbg;
#endif
} kconn_t;

struct kafka_producer_s {
    char host[256];
    int  port;
    char client_id[64];
    int  use_ssl;
    char ssl_ca_file[512];
    char ssl_cert_file[512];
    char ssl_key_file[512];
    char ssl_key_password[128];
    int  ssl_insecure;
    int  timeout_ms;

    kafka_msg_t queue[KAFKA_QUEUE_CAPACITY];
    int head;
    int tail;
    int count;
    int stopping;

    kconn_t conn;
    int32_t correlation_id;

    kafka_stats_t stats;
    char last_error[256];

#ifdef _WIN32
    CRITICAL_SECTION lock;
    HANDLE           event_avail;
    HANDLE           event_empty;
    HANDLE           thread;
    int              wsa_inited;
#else
    pthread_mutex_t lock;
    pthread_cond_t  cond_avail;
    pthread_cond_t  cond_empty;
    pthread_t       thread;
#endif
};

/* ---------- CRC32-C (Castagnoli, poly 0x82F63B78) ---------- */
static uint32_t crc32c_table[256];
static int crc32c_ready = 0;

static void crc32c_init(void) {
    uint32_t i, j, crc;
    if (crc32c_ready) return;
    for (i = 0; i < 256; i++) {
        crc = i;
        for (j = 0; j < 8; j++) {
            crc = (crc & 1) ? ((crc >> 1) ^ 0x82F63B78u) : (crc >> 1);
        }
        crc32c_table[i] = crc;
    }
    crc32c_ready = 1;
}

static uint32_t crc32c_compute(const uint8_t *data, size_t len) {
    uint32_t crc = 0xFFFFFFFFu;
    size_t i;
    crc32c_init();
    for (i = 0; i < len; i++) {
        crc = (crc >> 8) ^ crc32c_table[(crc ^ data[i]) & 0xFFu];
    }
    return crc ^ 0xFFFFFFFFu;
}

/* ---------- Big-endian & Varint helpers ---------- */
static void put_be16(uint8_t *p, uint16_t v) {
    p[0] = (uint8_t)((v >> 8) & 0xFF);
    p[1] = (uint8_t)(v & 0xFF);
}

static void put_be32(uint8_t *p, uint32_t v) {
    p[0] = (uint8_t)((v >> 24) & 0xFF);
    p[1] = (uint8_t)((v >> 16) & 0xFF);
    p[2] = (uint8_t)((v >> 8) & 0xFF);
    p[3] = (uint8_t)(v & 0xFF);
}

static void put_be64(uint8_t *p, uint64_t v) {
    put_be32(p, (uint32_t)(v >> 32));
    put_be32(p + 4, (uint32_t)(v & 0xFFFFFFFFu));
}

static uint16_t get_be16(const uint8_t *p) {
    return (uint16_t)(((uint16_t)p[0] << 8) | (uint16_t)p[1]);
}

static uint32_t get_be32(const uint8_t *p) {
    return ((uint32_t)p[0] << 24) |
           ((uint32_t)p[1] << 16) |
           ((uint32_t)p[2] << 8)  |
           ((uint32_t)p[3]);
}

static size_t put_varint(uint8_t *p, int64_t val) {
    uint64_t u = ((uint64_t)val << 1) ^ (uint64_t)(val >> 63);
    size_t n = 0;
    while (u >= 0x80u) {
        p[n++] = (uint8_t)((u & 0x7Fu) | 0x80u);
        u >>= 7;
    }
    p[n++] = (uint8_t)u;
    return n;
}

static void parse_broker(const char *broker, char *host, size_t host_sz, int *port) {
    const char *colon;
    size_t len;

    if (!broker || !broker[0]) {
        broker = "127.0.0.1:9092";
    }
    colon = strrchr(broker, ':');
    if (colon) {
        len = (size_t)(colon - broker);
        if (len >= host_sz) len = host_sz - 1;
        memcpy(host, broker, len);
        host[len] = '\0';
        *port = atoi(colon + 1);
        if (*port <= 0 || *port > 65535) *port = 9092;
    } else {
        strncpy(host, broker, host_sz - 1);
        host[host_sz - 1] = '\0';
        *port = 9092;
    }
}

static void copy_str(char *dst, size_t dst_sz, const char *src) {
    if (!dst || dst_sz == 0) return;
    if (!src) {
        dst[0] = '\0';
        return;
    }
    strncpy(dst, src, dst_sz - 1);
    dst[dst_sz - 1] = '\0';
}

/* ---------- Transport layer (TCP + optional mbedTLS SSL/TLS) ---------- */
static void kconn_init(kconn_t *c) {
    memset(c, 0, sizeof(*c));
    c->sock = KSOCK_INVALID;
}

static void kconn_close(kconn_t *c) {
    if (!c) return;
#ifdef KAFKA_USE_MBEDTLS
    if (c->tls_inited) {
        if (c->sock != KSOCK_INVALID) {
            mbedtls_ssl_close_notify(&c->ssl);
        }
        mbedtls_ssl_free(&c->ssl);
        mbedtls_ssl_config_free(&c->conf);
        mbedtls_x509_crt_free(&c->cacert);
        mbedtls_x509_crt_free(&c->clicert);
        mbedtls_pk_free(&c->pkey);
        mbedtls_ctr_drbg_free(&c->ctr_drbg);
        mbedtls_entropy_free(&c->entropy);
        c->tls_inited = 0;
    }
#endif
    if (c->sock != KSOCK_INVALID) {
        ksock_close(c->sock);
        c->sock = KSOCK_INVALID;
    }
}

static int kconn_is_open(const kconn_t *c) {
    return c && c->sock != KSOCK_INVALID;
}

static ksock_t ksock_connect_tcp(const char *host, int port, int timeout_ms, char *err_buf, size_t err_sz) {
    struct addrinfo hints, *res = NULL, *rp;
    char port_str[16];
    ksock_t s = KSOCK_INVALID;
    int rc;

    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_STREAM;
    snprintf(port_str, sizeof(port_str), "%d", port);

    rc = getaddrinfo(host, port_str, &hints, &res);
    if (rc != 0 || !res) {
        if (err_buf && err_sz) snprintf(err_buf, err_sz, "DNS lookup failed for %s:%d", host, port);
        return KSOCK_INVALID;
    }

    for (rp = res; rp != NULL; rp = rp->ai_next) {
        s = socket(rp->ai_family, rp->ai_socktype, rp->ai_protocol);
        if (s == KSOCK_INVALID) continue;
        {
            int nodelay = 1;
            setsockopt(s, IPPROTO_TCP, TCP_NODELAY, (const char *)&nodelay, sizeof(nodelay));
#ifdef _WIN32
            DWORD tv = (DWORD)(timeout_ms > 0 ? timeout_ms : 5000);
            setsockopt(s, SOL_SOCKET, SO_RCVTIMEO, (const char *)&tv, sizeof(tv));
            setsockopt(s, SOL_SOCKET, SO_SNDTIMEO, (const char *)&tv, sizeof(tv));
#else
            struct timeval tv;
            int ms = timeout_ms > 0 ? timeout_ms : 5000;
            tv.tv_sec = ms / 1000;
            tv.tv_usec = (ms % 1000) * 1000;
            setsockopt(s, SOL_SOCKET, SO_RCVTIMEO, (const char *)&tv, sizeof(tv));
            setsockopt(s, SOL_SOCKET, SO_SNDTIMEO, (const char *)&tv, sizeof(tv));
#endif
        }
        if (connect(s, rp->ai_addr, (int)rp->ai_addrlen) == 0) {
            break;
        }
        ksock_close(s);
        s = KSOCK_INVALID;
    }

    freeaddrinfo(res);

    if (s == KSOCK_INVALID && err_buf && err_sz) {
        snprintf(err_buf, err_sz, "TCP connect failed to %s:%d", host, port);
    }
    return s;
}

#ifdef KAFKA_USE_MBEDTLS
static int ksock_bio_send(void *ctx, const unsigned char *buf, size_t len) {
    ksock_t s = *(ksock_t *)ctx;
    int n = send(s, (const char *)buf, (int)len, 0);
    if (n < 0) {
        return MBEDTLS_ERR_SSL_INTERNAL_ERROR;
    }
    return n;
}

static int ksock_bio_recv(void *ctx, unsigned char *buf, size_t len) {
    ksock_t s = *(ksock_t *)ctx;
    int n = recv(s, (char *)buf, (int)len, 0);
    if (n < 0) {
        return MBEDTLS_ERR_SSL_INTERNAL_ERROR;
    }
    if (n == 0) {
        return MBEDTLS_ERR_SSL_PEER_CLOSE_NOTIFY;
    }
    return n;
}

static void fmt_mbedtls_err(const char *prefix, int ret, char *err_buf, size_t err_sz) {
    char mb[128] = {0};
    if (!err_buf || err_sz == 0) return;
    mbedtls_strerror(ret, mb, sizeof(mb));
    snprintf(err_buf, err_sz, "%s: %s (-0x%04X)", prefix, mb, (unsigned int)(-ret));
}
#endif

static int kconn_open(
    kconn_t *c,
    const char *host, int port, int timeout_ms,
    int use_ssl,
    const char *ssl_ca_file,
    const char *ssl_cert_file,
    const char *ssl_key_file,
    const char *ssl_key_password,
    int ssl_insecure,
    char *err_buf, size_t err_sz)
{
    kconn_close(c);
    c->use_ssl = use_ssl;
    c->sock = ksock_connect_tcp(host, port, timeout_ms, err_buf, err_sz);
    if (c->sock == KSOCK_INVALID) {
        return -1;
    }

    if (!use_ssl) {
        return 0;
    }

#ifdef KAFKA_USE_MBEDTLS
    {
        const char *pers = "quake3-kafka-tls";
        int ret;

        mbedtls_ssl_init(&c->ssl);
        mbedtls_ssl_config_init(&c->conf);
        mbedtls_x509_crt_init(&c->cacert);
        mbedtls_x509_crt_init(&c->clicert);
        mbedtls_pk_init(&c->pkey);
        mbedtls_entropy_init(&c->entropy);
        mbedtls_ctr_drbg_init(&c->ctr_drbg);
        c->tls_inited = 1;

        ret = mbedtls_ctr_drbg_seed(&c->ctr_drbg, mbedtls_entropy_func, &c->entropy,
                                    (const unsigned char *)pers, strlen(pers));
        if (ret != 0) {
            fmt_mbedtls_err("TLS RNG seed failed", ret, err_buf, err_sz);
            kconn_close(c);
            return -1;
        }

        ret = mbedtls_ssl_config_defaults(&c->conf,
                                          MBEDTLS_SSL_IS_CLIENT,
                                          MBEDTLS_SSL_TRANSPORT_STREAM,
                                          MBEDTLS_SSL_PRESET_DEFAULT);
        if (ret != 0) {
            fmt_mbedtls_err("TLS config defaults failed", ret, err_buf, err_sz);
            kconn_close(c);
            return -1;
        }

        mbedtls_ssl_conf_rng(&c->conf, mbedtls_ctr_drbg_random, &c->ctr_drbg);

        if (ssl_insecure) {
            mbedtls_ssl_conf_authmode(&c->conf, MBEDTLS_SSL_VERIFY_NONE);
        } else {
            if (ssl_ca_file && ssl_ca_file[0]) {
                ret = mbedtls_x509_crt_parse_file(&c->cacert, ssl_ca_file);
                if (ret < 0) {
                    fmt_mbedtls_err("Failed to load SSL CA file", ret, err_buf, err_sz);
                    kconn_close(c);
                    return -1;
                }
                mbedtls_ssl_conf_ca_chain(&c->conf, &c->cacert, NULL);
                mbedtls_ssl_conf_authmode(&c->conf, MBEDTLS_SSL_VERIFY_REQUIRED);
            } else {
                if (err_buf && err_sz) {
                    snprintf(err_buf, err_sz, "SSL enabled without g_kafkaSslCaFile (set g_kafkaSslCaFile or g_kafkaSslInsecure 1)");
                }
                kconn_close(c);
                return -1;
            }
        }

        /* Optional client certificate + private key for mutual TLS (mTLS) */
        if (ssl_cert_file && ssl_cert_file[0] && ssl_key_file && ssl_key_file[0]) {
            ret = mbedtls_x509_crt_parse_file(&c->clicert, ssl_cert_file);
            if (ret < 0) {
                fmt_mbedtls_err("Failed to load SSL client cert", ret, err_buf, err_sz);
                kconn_close(c);
                return -1;
            }
            ret = mbedtls_pk_parse_keyfile(&c->pkey, ssl_key_file,
                                           (ssl_key_password && ssl_key_password[0]) ? ssl_key_password : NULL,
                                           mbedtls_ctr_drbg_random, &c->ctr_drbg);
            if (ret != 0) {
                fmt_mbedtls_err("Failed to load SSL client key", ret, err_buf, err_sz);
                kconn_close(c);
                return -1;
            }
            ret = mbedtls_ssl_conf_own_cert(&c->conf, &c->clicert, &c->pkey);
            if (ret != 0) {
                fmt_mbedtls_err("Failed to configure SSL client cert", ret, err_buf, err_sz);
                kconn_close(c);
                return -1;
            }
        }

        ret = mbedtls_ssl_setup(&c->ssl, &c->conf);
        if (ret != 0) {
            fmt_mbedtls_err("TLS setup failed", ret, err_buf, err_sz);
            kconn_close(c);
            return -1;
        }

        ret = mbedtls_ssl_set_hostname(&c->ssl, host);
        if (ret != 0) {
            fmt_mbedtls_err("TLS set hostname failed", ret, err_buf, err_sz);
            kconn_close(c);
            return -1;
        }

        mbedtls_ssl_set_bio(&c->ssl, &c->sock, ksock_bio_send, ksock_bio_recv, NULL);

        while ((ret = mbedtls_ssl_handshake(&c->ssl)) != 0) {
            if (ret != MBEDTLS_ERR_SSL_WANT_READ && ret != MBEDTLS_ERR_SSL_WANT_WRITE) {
                fmt_mbedtls_err("TLS handshake failed", ret, err_buf, err_sz);
                kconn_close(c);
                return -1;
            }
        }

        if (!ssl_insecure) {
            uint32_t flags = mbedtls_ssl_get_verify_result(&c->ssl);
            if (flags != 0) {
                char vbuf[128] = {0};
                mbedtls_x509_crt_verify_info(vbuf, sizeof(vbuf), "", flags);
                if (err_buf && err_sz) {
                    snprintf(err_buf, err_sz, "TLS cert verify failed: %s", vbuf);
                }
                kconn_close(c);
                return -1;
            }
        }
        return 0;
    }
#else
    if (err_buf && err_sz) {
        snprintf(err_buf, err_sz, "SSL requested but binary was compiled without mbedTLS support");
    }
    kconn_close(c);
    return -1;
#endif
}

static int kconn_send_all(kconn_t *c, const uint8_t *buf, size_t len) {
    size_t sent = 0;
    while (sent < len) {
        int n;
#ifdef KAFKA_USE_MBEDTLS
        if (c->use_ssl) {
            n = mbedtls_ssl_write(&c->ssl, buf + sent, len - sent);
            if (n == MBEDTLS_ERR_SSL_WANT_READ || n == MBEDTLS_ERR_SSL_WANT_WRITE) continue;
            if (n <= 0) return -1;
            sent += (size_t)n;
            continue;
        }
#endif
        n = send(c->sock, (const char *)(buf + sent), (int)(len - sent), 0);
        if (n <= 0) return -1;
        sent += (size_t)n;
    }
    return 0;
}

static int kconn_recv_all(kconn_t *c, uint8_t *buf, size_t len) {
    size_t got = 0;
    while (got < len) {
        int n;
#ifdef KAFKA_USE_MBEDTLS
        if (c->use_ssl) {
            n = mbedtls_ssl_read(&c->ssl, buf + got, len - got);
            if (n == MBEDTLS_ERR_SSL_WANT_READ || n == MBEDTLS_ERR_SSL_WANT_WRITE) continue;
            if (n <= 0) return -1;
            got += (size_t)n;
            continue;
        }
#endif
        n = recv(c->sock, (char *)(buf + got), (int)(len - got), 0);
        if (n <= 0) return -1;
        got += (size_t)n;
    }
    return 0;
}

/* ---------- Build ProduceRequest v3 with RecordBatch v2 ---------- */
static size_t build_produce_request_v3(
    uint8_t *out, size_t out_cap,
    int32_t correlation_id,
    const char *client_id,
    const char *topic,
    int32_t timeout_ms,
    const uint8_t *key, size_t key_len,
    const uint8_t *value, size_t value_len,
    int64_t timestamp_ms)
{
    uint8_t record_body[KAFKA_MAX_KEY_LEN + KAFKA_MAX_VAL_LEN + 64];
    size_t rec_body_len = 0;

    uint8_t record_full[KAFKA_MAX_KEY_LEN + KAFKA_MAX_VAL_LEN + 80];
    size_t rec_full_len = 0;

    size_t client_id_len = client_id ? strlen(client_id) : 0;
    size_t topic_len = topic ? strlen(topic) : 0;
    size_t batch_total_len;
    size_t pos = 4;
    size_t batch_start, crc_pos, crc_data_start;
    uint32_t crc;

    record_body[rec_body_len++] = 0;
    rec_body_len += put_varint(record_body + rec_body_len, 0);
    rec_body_len += put_varint(record_body + rec_body_len, 0);
    if (key && key_len > 0) {
        rec_body_len += put_varint(record_body + rec_body_len, (int64_t)key_len);
        memcpy(record_body + rec_body_len, key, key_len);
        rec_body_len += key_len;
    } else {
        rec_body_len += put_varint(record_body + rec_body_len, -1);
    }
    rec_body_len += put_varint(record_body + rec_body_len, (int64_t)value_len);
    if (value && value_len > 0) {
        memcpy(record_body + rec_body_len, value, value_len);
        rec_body_len += value_len;
    }
    rec_body_len += put_varint(record_body + rec_body_len, 0);

    rec_full_len += put_varint(record_full, (int64_t)rec_body_len);
    memcpy(record_full + rec_full_len, record_body, rec_body_len);
    rec_full_len += rec_body_len;

    batch_total_len = 61 + rec_full_len;

    if (pos + 2 + 2 + 4 + 2 + client_id_len + 2 + 2 + 4 + 4 + 2 + topic_len + 4 + 4 + 4 + batch_total_len > out_cap) {
        return 0;
    }

    put_be16(out + pos, 0); pos += 2;
    put_be16(out + pos, 3); pos += 2;
    put_be32(out + pos, (uint32_t)correlation_id); pos += 4;
    put_be16(out + pos, (uint16_t)client_id_len); pos += 2;
    if (client_id_len > 0) {
        memcpy(out + pos, client_id, client_id_len);
        pos += client_id_len;
    }

    put_be16(out + pos, (uint16_t)-1); pos += 2;
    put_be16(out + pos, 1); pos += 2;
    put_be32(out + pos, (uint32_t)(timeout_ms > 0 ? timeout_ms : 5000)); pos += 4;
    put_be32(out + pos, 1); pos += 4;
    put_be16(out + pos, (uint16_t)topic_len); pos += 2;
    memcpy(out + pos, topic, topic_len); pos += topic_len;
    put_be32(out + pos, 1); pos += 4;
    put_be32(out + pos, 0); pos += 4;
    put_be32(out + pos, (uint32_t)batch_total_len); pos += 4;

    batch_start = pos;
    put_be64(out + pos, 0); pos += 8;
    put_be32(out + pos, (uint32_t)(batch_total_len - 12)); pos += 4;
    put_be32(out + pos, 0); pos += 4;
    out[pos++] = 2;
    crc_pos = pos;
    put_be32(out + pos, 0); pos += 4;

    crc_data_start = pos;
    put_be16(out + pos, 0); pos += 2;
    put_be32(out + pos, 0); pos += 4;
    put_be64(out + pos, (uint64_t)timestamp_ms); pos += 8;
    put_be64(out + pos, (uint64_t)timestamp_ms); pos += 8;
    put_be64(out + pos, (uint64_t)(int64_t)-1); pos += 8;
    put_be16(out + pos, (uint16_t)-1); pos += 2;
    put_be32(out + pos, (uint32_t)-1); pos += 4;
    put_be32(out + pos, 1); pos += 4;

    memcpy(out + pos, record_full, rec_full_len);
    pos += rec_full_len;

    crc = crc32c_compute(out + crc_data_start, pos - crc_data_start);
    put_be32(out + crc_pos, crc);

    if (pos - batch_start != batch_total_len) {
        return 0;
    }

    put_be32(out, (uint32_t)(pos - 4));
    return pos;
}

static int send_and_parse_produce(
    kconn_t *c,
    const uint8_t *frame, size_t frame_len,
    int32_t expected_corr_id,
    char *err_buf, size_t err_sz)
{
    uint8_t hdr[4];
    uint32_t resp_len;
    uint8_t resp[1024];
    size_t pos = 0;
    int32_t corr_id;
    uint32_t topic_count, part_count;
    uint16_t topic_len;
    int16_t error_code;

    if (kconn_send_all(c, frame, frame_len) != 0) {
        if (err_buf && err_sz) snprintf(err_buf, err_sz, "Send failed");
        return -1;
    }

    if (kconn_recv_all(c, hdr, 4) != 0) {
        if (err_buf && err_sz) snprintf(err_buf, err_sz, "Recv response header failed");
        return -1;
    }

    resp_len = get_be32(hdr);
    if (resp_len == 0 || resp_len > sizeof(resp)) {
        if (err_buf && err_sz) snprintf(err_buf, err_sz, "Invalid ProduceResponse size: %u", resp_len);
        return -1;
    }

    if (kconn_recv_all(c, resp, resp_len) != 0) {
        if (err_buf && err_sz) snprintf(err_buf, err_sz, "Recv response body failed");
        return -1;
    }

    if (resp_len < 16) {
        if (err_buf && err_sz) snprintf(err_buf, err_sz, "Truncated ProduceResponse");
        return -1;
    }

    corr_id = (int32_t)get_be32(resp + pos); pos += 4;
    if (corr_id != expected_corr_id) {
        if (err_buf && err_sz) snprintf(err_buf, err_sz, "Correlation ID mismatch (%d != %d)", corr_id, expected_corr_id);
        return -1;
    }

    topic_count = get_be32(resp + pos); pos += 4;
    if (topic_count < 1 || pos + 2 > resp_len) {
        if (err_buf && err_sz) snprintf(err_buf, err_sz, "Empty ProduceResponse topics");
        return -1;
    }
    topic_len = get_be16(resp + pos); pos += 2;
    if (pos + topic_len + 4 > resp_len) {
        if (err_buf && err_sz) snprintf(err_buf, err_sz, "Truncated topic in ProduceResponse");
        return -1;
    }
    pos += topic_len;

    part_count = get_be32(resp + pos); pos += 4;
    if (part_count < 1 || pos + 6 > resp_len) {
        if (err_buf && err_sz) snprintf(err_buf, err_sz, "Empty partition response");
        return -1;
    }
    pos += 4;
    error_code = (int16_t)get_be16(resp + pos);
    if (error_code != 0) {
        if (err_buf && err_sz) snprintf(err_buf, err_sz, "Kafka broker error_code=%d", (int)error_code);
        return -1;
    }
    return 0;
}

/* ---------- Worker thread ---------- */
static void producer_send_one(kafka_producer_t *p, const kafka_msg_t *msg) {
    uint8_t frame[KAFKA_FRAME_BUF_SIZE];
    size_t frame_len;
    char err[256] = {0};
    int attempt;
    int ok = 0;

    p->correlation_id++;
    frame_len = build_produce_request_v3(
        frame, sizeof(frame),
        p->correlation_id,
        p->client_id,
        msg->topic,
        p->timeout_ms,
        (const uint8_t *)msg->key, msg->key_len,
        (const uint8_t *)msg->value, msg->value_len,
        msg->timestamp_ms);

    if (frame_len == 0) {
        snprintf(err, sizeof(err), "Failed to serialize ProduceRequest");
    } else {
        for (attempt = 0; attempt < 2; attempt++) {
            if (!kconn_is_open(&p->conn)) {
                if (kconn_open(&p->conn, p->host, p->port, p->timeout_ms,
                               p->use_ssl, p->ssl_ca_file, p->ssl_cert_file,
                               p->ssl_key_file, p->ssl_key_password, p->ssl_insecure,
                               err, sizeof(err)) != 0) {
                    continue;
                }
            }
            if (send_and_parse_produce(&p->conn, frame, frame_len, p->correlation_id, err, sizeof(err)) == 0) {
                ok = 1;
                break;
            }
            kconn_close(&p->conn);
        }
    }

#ifdef _WIN32
    EnterCriticalSection(&p->lock);
#else
    pthread_mutex_lock(&p->lock);
#endif
    if (ok) {
        p->stats.sent++;
        p->last_error[0] = '\0';
    } else {
        p->stats.failed++;
        copy_str(p->last_error, sizeof(p->last_error), err);
    }
#ifdef _WIN32
    LeaveCriticalSection(&p->lock);
#else
    pthread_mutex_unlock(&p->lock);
#endif
}

#ifdef _WIN32
static DWORD WINAPI producer_thread_main(LPVOID arg)
#else
static void *producer_thread_main(void *arg)
#endif
{
    kafka_producer_t *p = (kafka_producer_t *)arg;
    kafka_msg_t msg;

    for (;;) {
        int has_msg = 0;
        int done = 0;

#ifdef _WIN32
        EnterCriticalSection(&p->lock);
        if (p->count > 0) {
            msg = p->queue[p->head];
            p->head = (p->head + 1) % KAFKA_QUEUE_CAPACITY;
            p->count--;
            has_msg = 1;
            if (p->count == 0) SetEvent(p->event_empty);
        } else if (p->stopping) {
            done = 1;
        }
        LeaveCriticalSection(&p->lock);

        if (done) break;
        if (!has_msg) {
            WaitForSingleObject(p->event_avail, 100);
            continue;
        }
#else
        pthread_mutex_lock(&p->lock);
        while (p->count == 0 && !p->stopping) {
            pthread_cond_wait(&p->cond_avail, &p->lock);
        }
        if (p->count > 0) {
            msg = p->queue[p->head];
            p->head = (p->head + 1) % KAFKA_QUEUE_CAPACITY;
            p->count--;
            has_msg = 1;
            if (p->count == 0) pthread_cond_broadcast(&p->cond_empty);
        } else if (p->stopping) {
            done = 1;
        }
        pthread_mutex_unlock(&p->lock);

        if (done) break;
        if (!has_msg) continue;
#endif
        producer_send_one(p, &msg);
    }

    kconn_close(&p->conn);

#ifdef _WIN32
    return 0;
#else
    return NULL;
#endif
}

/* ---------- Public API ---------- */
kafka_producer_t *kafka_producer_create(const kafka_config_t *cfg) {
    kafka_producer_t *p = (kafka_producer_t *)calloc(1, sizeof(*p));
    if (!p) return NULL;

    crc32c_init();
    kconn_init(&p->conn);

    parse_broker(cfg ? cfg->broker : NULL, p->host, sizeof(p->host), &p->port);
    copy_str(p->client_id, sizeof(p->client_id), (cfg && cfg->client_id && cfg->client_id[0]) ? cfg->client_id : "quake3-kafka-mod");
    p->use_ssl = (cfg && cfg->use_ssl) ? 1 : 0;
    copy_str(p->ssl_ca_file, sizeof(p->ssl_ca_file), cfg ? cfg->ssl_ca_file : NULL);
    copy_str(p->ssl_cert_file, sizeof(p->ssl_cert_file), cfg ? cfg->ssl_cert_file : NULL);
    copy_str(p->ssl_key_file, sizeof(p->ssl_key_file), cfg ? cfg->ssl_key_file : NULL);
    copy_str(p->ssl_key_password, sizeof(p->ssl_key_password), cfg ? cfg->ssl_key_password : NULL);
    p->ssl_insecure = (cfg && cfg->ssl_insecure) ? 1 : 0;
    p->timeout_ms = (cfg && cfg->timeout_ms > 0) ? cfg->timeout_ms : 5000;

#ifdef _WIN32
    {
        WSADATA wsa;
        if (WSAStartup(MAKEWORD(2, 2), &wsa) == 0) p->wsa_inited = 1;
    }
    InitializeCriticalSection(&p->lock);
    p->event_avail = CreateEventA(NULL, FALSE, FALSE, NULL);
    p->event_empty = CreateEventA(NULL, TRUE, TRUE, NULL);
    p->thread = CreateThread(NULL, 0, producer_thread_main, p, 0, NULL);
    if (!p->thread) {
        CloseHandle(p->event_avail);
        CloseHandle(p->event_empty);
        DeleteCriticalSection(&p->lock);
        if (p->wsa_inited) WSACleanup();
        free(p);
        return NULL;
    }
#else
    pthread_mutex_init(&p->lock, NULL);
    pthread_cond_init(&p->cond_avail, NULL);
    pthread_cond_init(&p->cond_empty, NULL);
    if (pthread_create(&p->thread, NULL, producer_thread_main, p) != 0) {
        pthread_cond_destroy(&p->cond_avail);
        pthread_cond_destroy(&p->cond_empty);
        pthread_mutex_destroy(&p->lock);
        free(p);
        return NULL;
    }
#endif
    return p;
}

int kafka_producer_enqueue(kafka_producer_t *p, const char *topic,
                           const char *key, const char *value, size_t value_len,
                           int64_t timestamp_ms)
{
    int queued = 0;
    size_t klen;

    if (!p || !topic || !topic[0] || !value || value_len == 0) {
        return 0;
    }
    if (value_len >= KAFKA_MAX_VAL_LEN) value_len = KAFKA_MAX_VAL_LEN - 1;
    klen = key ? strlen(key) : 0;
    if (klen >= KAFKA_MAX_KEY_LEN) klen = KAFKA_MAX_KEY_LEN - 1;

#ifdef _WIN32
    EnterCriticalSection(&p->lock);
    if (!p->stopping && p->count < KAFKA_QUEUE_CAPACITY) {
        kafka_msg_t *slot = &p->queue[p->tail];
        copy_str(slot->topic, sizeof(slot->topic), topic);
        if (klen > 0) memcpy(slot->key, key, klen);
        slot->key[klen] = '\0';
        slot->key_len = klen;
        memcpy(slot->value, value, value_len);
        slot->value[value_len] = '\0';
        slot->value_len = value_len;
        slot->timestamp_ms = timestamp_ms;
        p->tail = (p->tail + 1) % KAFKA_QUEUE_CAPACITY;
        p->count++;
        p->stats.enqueued++;
        ResetEvent(p->event_empty);
        SetEvent(p->event_avail);
        queued = 1;
    } else {
        p->stats.dropped++;
    }
    LeaveCriticalSection(&p->lock);
#else
    pthread_mutex_lock(&p->lock);
    if (!p->stopping && p->count < KAFKA_QUEUE_CAPACITY) {
        kafka_msg_t *slot = &p->queue[p->tail];
        copy_str(slot->topic, sizeof(slot->topic), topic);
        if (klen > 0) memcpy(slot->key, key, klen);
        slot->key[klen] = '\0';
        slot->key_len = klen;
        memcpy(slot->value, value, value_len);
        slot->value[value_len] = '\0';
        slot->value_len = value_len;
        slot->timestamp_ms = timestamp_ms;
        p->tail = (p->tail + 1) % KAFKA_QUEUE_CAPACITY;
        p->count++;
        p->stats.enqueued++;
        pthread_cond_signal(&p->cond_avail);
        queued = 1;
    } else {
        p->stats.dropped++;
    }
    pthread_mutex_unlock(&p->lock);
#endif
    return queued;
}

void kafka_producer_destroy(kafka_producer_t *p, int timeout_ms) {
    if (!p) return;
    if (timeout_ms < 0) timeout_ms = 2000;

#ifdef _WIN32
    WaitForSingleObject(p->event_empty, (DWORD)timeout_ms);

    EnterCriticalSection(&p->lock);
    p->stopping = 1;
    SetEvent(p->event_avail);
    LeaveCriticalSection(&p->lock);

    WaitForSingleObject(p->thread, (DWORD)(timeout_ms + 500));
    CloseHandle(p->thread);
    CloseHandle(p->event_avail);
    CloseHandle(p->event_empty);
    DeleteCriticalSection(&p->lock);
    if (p->wsa_inited) WSACleanup();
#else
    pthread_mutex_lock(&p->lock);
    p->stopping = 1;
    pthread_cond_broadcast(&p->cond_avail);
    pthread_mutex_unlock(&p->lock);

    pthread_join(p->thread, NULL);
    pthread_cond_destroy(&p->cond_avail);
    pthread_cond_destroy(&p->cond_empty);
    pthread_mutex_destroy(&p->lock);
#endif
    free(p);
}

void kafka_producer_get_stats(kafka_producer_t *p, kafka_stats_t *out) {
    if (!p || !out) return;
#ifdef _WIN32
    EnterCriticalSection(&p->lock);
    *out = p->stats;
    LeaveCriticalSection(&p->lock);
#else
    pthread_mutex_lock(&p->lock);
    *out = p->stats;
    pthread_mutex_unlock(&p->lock);
#endif
}

void kafka_producer_last_error(kafka_producer_t *p, char *buf, size_t buf_size) {
    if (!p || !buf || buf_size == 0) return;
#ifdef _WIN32
    EnterCriticalSection(&p->lock);
    copy_str(buf, buf_size, p->last_error);
    LeaveCriticalSection(&p->lock);
#else
    pthread_mutex_lock(&p->lock);
    copy_str(buf, buf_size, p->last_error);
    pthread_mutex_unlock(&p->lock);
#endif
}

int kafka_produce_sync(const kafka_config_t *cfg, const char *topic,
                       const char *key, const char *value, size_t value_len,
                       int64_t timestamp_ms, char *err_buf, size_t err_buf_size)
{
    char host[256];
    int port = 9092;
    kconn_t conn;
    uint8_t frame[KAFKA_FRAME_BUF_SIZE];
    size_t frame_len;
    int rc;
    int timeout_ms = (cfg && cfg->timeout_ms > 0) ? cfg->timeout_ms : 5000;

    crc32c_init();
    kconn_init(&conn);
    parse_broker(cfg ? cfg->broker : NULL, host, sizeof(host), &port);
    frame_len = build_produce_request_v3(
        frame, sizeof(frame), 1,
        (cfg && cfg->client_id && cfg->client_id[0]) ? cfg->client_id : "quake3-kafka-sync",
        (topic && topic[0]) ? topic : "quake3-deaths",
        timeout_ms,
        (const uint8_t *)key, key ? strlen(key) : 0,
        (const uint8_t *)value, value_len,
        timestamp_ms);

    if (frame_len == 0) {
        if (err_buf && err_buf_size) snprintf(err_buf, err_buf_size, "Payload too large");
        return -1;
    }

    if (kconn_open(&conn, host, port, timeout_ms,
                   (cfg && cfg->use_ssl) ? 1 : 0,
                   cfg ? cfg->ssl_ca_file : NULL,
                   cfg ? cfg->ssl_cert_file : NULL,
                   cfg ? cfg->ssl_key_file : NULL,
                   cfg ? cfg->ssl_key_password : NULL,
                   (cfg && cfg->ssl_insecure) ? 1 : 0,
                   err_buf, err_buf_size) != 0) {
        return -1;
    }

    rc = send_and_parse_produce(&conn, frame, frame_len, 1, err_buf, err_buf_size);
    kconn_close(&conn);
    return rc;
}
