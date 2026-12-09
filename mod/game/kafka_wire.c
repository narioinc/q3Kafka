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

static uint64_t get_be64(const uint8_t *p) {
    return ((uint64_t)get_be32(p) << 32) | (uint64_t)get_be32(p + 4);
}

static int get_varint(const uint8_t *buf, size_t len, size_t *pos, int64_t *out) {
    uint64_t u = 0;
    int shift = 0;
    while (*pos < len && shift < 64) {
        uint8_t b = buf[(*pos)++];
        u |= (uint64_t)(b & 0x7Fu) << shift;
        if ((b & 0x80u) == 0) {
            *out = (int64_t)((u >> 1) ^ (uint64_t)(-(int64_t)(u & 1u)));
            return 0;
        }
        shift += 7;
    }
    return -1;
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
    (void)ssl_ca_file;
    (void)ssl_cert_file;
    (void)ssl_key_file;
    (void)ssl_key_password;
    (void)ssl_insecure;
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

/* ============================================================================
 * Async single-partition Kafka Consumer (ListOffsets v1 + Fetch v4)
 * ============================================================================ */

#define KAFKA_CONSUMER_MAX_VAL  2048
#define KAFKA_FETCH_RESP_MAX    (128 * 1024)

struct kafka_consumer_s {
    char host[256];
    int  port;
    char topic[KAFKA_MAX_TOPIC_LEN];
    char client_id[64];
    int  use_ssl;
    char ssl_ca_file[512];
    char ssl_cert_file[512];
    char ssl_key_file[512];
    char ssl_key_password[128];
    int  ssl_insecure;
    int  timeout_ms;
    int  start_from_earliest;

    kconn_t conn;
    int32_t correlation_id;
    int     offset_initialized;
    int64_t next_offset;

    int     can_fetch;
    int     stopping;

    /* 1-slot handoff buffer so we never read ahead past the caller's cap */
    int     has_msg;
    char    msg_val[KAFKA_CONSUMER_MAX_VAL];
    int64_t msg_offset;
    int64_t msg_timestamp_ms;

    kafka_consumer_stats_t stats;
    char last_error[256];

#ifdef _WIN32
    CRITICAL_SECTION lock;
    HANDLE           event_wake;
    HANDLE           thread;
    int              wsa_inited;
#else
    pthread_mutex_t lock;
    pthread_cond_t  cond_wake;
    pthread_t       thread;
#endif
};

static void ksleep_ms(int ms) {
#ifdef _WIN32
    Sleep((DWORD)ms);
#else
    usleep((useconds_t)(ms * 1000));
#endif
}

static int consumer_list_offset(kafka_consumer_t *c, char *err_buf, size_t err_sz) {
    uint8_t req[512];
    uint8_t hdr[4];
    uint8_t resp[1024];
    size_t pos = 4;
    size_t cid_len = strlen(c->client_id);
    size_t topic_len = strlen(c->topic);
    uint32_t resp_len;
    int32_t corr_id;
    uint32_t t_cnt, p_cnt;
    uint16_t rt_len;
    int16_t err_code;
    int64_t offset;

    c->correlation_id++;
    put_be16(req + pos, 2); pos += 2;                      /* api_key = 2 (ListOffsets) */
    put_be16(req + pos, 1); pos += 2;                      /* api_version = 1 */
    put_be32(req + pos, (uint32_t)c->correlation_id); pos += 4;
    put_be16(req + pos, (uint16_t)cid_len); pos += 2;
    memcpy(req + pos, c->client_id, cid_len); pos += cid_len;

    put_be32(req + pos, (uint32_t)-1); pos += 4;           /* replica_id = -1 */
    put_be32(req + pos, 1); pos += 4;                      /* topics len = 1 */
    put_be16(req + pos, (uint16_t)topic_len); pos += 2;
    memcpy(req + pos, c->topic, topic_len); pos += topic_len;
    put_be32(req + pos, 1); pos += 4;                      /* partitions len = 1 */
    put_be32(req + pos, 0); pos += 4;                      /* partition = 0 */
    put_be64(req + pos, (uint64_t)(c->start_from_earliest ? (int64_t)-2 : (int64_t)-1)); pos += 8;
    put_be32(req, (uint32_t)(pos - 4));

    if (kconn_send_all(&c->conn, req, pos) != 0) {
        snprintf(err_buf, err_sz, "ListOffsets send failed");
        return -1;
    }
    if (kconn_recv_all(&c->conn, hdr, 4) != 0) {
        snprintf(err_buf, err_sz, "ListOffsets recv hdr failed");
        return -1;
    }
    resp_len = get_be32(hdr);
    if (resp_len < 16 || resp_len > sizeof(resp)) {
        snprintf(err_buf, err_sz, "Invalid ListOffsetsResponse size: %u", resp_len);
        return -1;
    }
    if (kconn_recv_all(&c->conn, resp, resp_len) != 0) {
        snprintf(err_buf, err_sz, "ListOffsets recv body failed");
        return -1;
    }

    pos = 0;
    corr_id = (int32_t)get_be32(resp + pos); pos += 4;
    if (corr_id != c->correlation_id) {
        snprintf(err_buf, err_sz, "ListOffsets corr_id mismatch");
        return -1;
    }
    t_cnt = get_be32(resp + pos); pos += 4;
    if (t_cnt < 1 || pos + 2 > resp_len) {
        snprintf(err_buf, err_sz, "ListOffsets empty topics");
        return -1;
    }
    rt_len = get_be16(resp + pos); pos += 2;
    if (pos + rt_len + 4 > resp_len) {
        snprintf(err_buf, err_sz, "ListOffsets truncated topic");
        return -1;
    }
    pos += rt_len;
    p_cnt = get_be32(resp + pos); pos += 4;
    if (p_cnt < 1 || pos + 22 > resp_len) {
        snprintf(err_buf, err_sz, "ListOffsets truncated partition");
        return -1;
    }
    pos += 4; /* partition */
    err_code = (int16_t)get_be16(resp + pos); pos += 2;
    if (err_code != 0) {
        snprintf(err_buf, err_sz, "ListOffsets broker error_code=%d", (int)err_code);
        return -1;
    }
    pos += 8; /* timestamp */
    offset = (int64_t)get_be64(resp + pos);
    if (offset < 0) offset = 0;
    c->next_offset = offset;
    c->offset_initialized = 1;
    return 0;
}

/* Parse RecordBatch v2 stream and extract the FIRST record with offset >= min_offset.
 * Returns 1 if a record was found, 0 if none, -1 on parse error. */
static int parse_record_batch_first(
    const uint8_t *data, size_t data_len,
    int64_t min_offset,
    char *out_val, size_t out_val_sz,
    int64_t *out_offset,
    int64_t *out_timestamp_ms)
{
    size_t bpos = 0;

    while (bpos + 12 <= data_len) {
        int64_t base_offset = (int64_t)get_be64(data + bpos);
        uint32_t batch_len = get_be32(data + bpos + 8);
        size_t batch_end = bpos + 12 + (size_t)batch_len;
        uint8_t magic;
        int64_t first_timestamp;
        int32_t rec_count, r;
        size_t rpos;

        if (batch_len < 49 || batch_end > data_len) {
            break;
        }
        magic = data[bpos + 16];
        if (magic != 2) {
            bpos = batch_end;
            continue;
        }
        first_timestamp = (int64_t)get_be64(data + bpos + 27);
        rec_count = (int32_t)get_be32(data + bpos + 57);
        rpos = bpos + 61;

        for (r = 0; r < rec_count && rpos < batch_end; r++) {
            int64_t rec_len = 0, ts_delta = 0, off_delta = 0, key_len = 0, val_len = 0;
            size_t rec_start, rec_end;

            if (get_varint(data, batch_end, &rpos, &rec_len) != 0 || rec_len < 0) {
                return -1;
            }
            rec_start = rpos;
            rec_end = rec_start + (size_t)rec_len;
            if (rec_end > batch_end) {
                return -1;
            }

            if (rpos >= rec_end) { rpos = rec_end; continue; }
            rpos++; /* attributes */
            if (get_varint(data, rec_end, &rpos, &ts_delta) != 0) { rpos = rec_end; continue; }
            if (get_varint(data, rec_end, &rpos, &off_delta) != 0) { rpos = rec_end; continue; }
            if (get_varint(data, rec_end, &rpos, &key_len) != 0) { rpos = rec_end; continue; }
            if (key_len > 0) {
                if (rpos + (size_t)key_len > rec_end) { rpos = rec_end; continue; }
                rpos += (size_t)key_len;
            }
            if (get_varint(data, rec_end, &rpos, &val_len) != 0) { rpos = rec_end; continue; }

            if (base_offset + off_delta >= min_offset) {
                size_t copy_n = 0;
                if (val_len > 0 && rpos + (size_t)val_len <= rec_end) {
                    copy_n = (size_t)val_len;
                    if (copy_n >= out_val_sz) copy_n = out_val_sz - 1;
                    memcpy(out_val, data + rpos, copy_n);
                }
                out_val[copy_n] = '\0';
                *out_offset = base_offset + off_delta;
                if (out_timestamp_ms) *out_timestamp_ms = first_timestamp + ts_delta;
                return 1;
            }
            rpos = rec_end;
        }
        bpos = batch_end;
    }
    return 0;
}

/* Returns 1 if a record was fetched, 0 if no new records yet, -1 on error */
static int consumer_fetch_one(kafka_consumer_t *c, char *out_val, size_t out_val_sz, int64_t *out_offset, int64_t *out_timestamp_ms, char *err_buf, size_t err_sz) {
    uint8_t req[512];
    uint8_t hdr[4];
    uint8_t *resp = NULL;
    size_t pos = 4;
    size_t cid_len = strlen(c->client_id);
    size_t topic_len = strlen(c->topic);
    uint32_t resp_len;
    int32_t corr_id;
    uint32_t t_cnt, p_cnt;
    uint16_t rt_len;
    int16_t err_code;
    int32_t aborted_cnt, records_len;
    int found = 0;

    c->correlation_id++;
    put_be16(req + pos, 1); pos += 2;                      /* api_key = 1 (Fetch) */
    put_be16(req + pos, 4); pos += 2;                      /* api_version = 4 */
    put_be32(req + pos, (uint32_t)c->correlation_id); pos += 4;
    put_be16(req + pos, (uint16_t)cid_len); pos += 2;
    memcpy(req + pos, c->client_id, cid_len); pos += cid_len;

    put_be32(req + pos, (uint32_t)-1); pos += 4;           /* replica_id = -1 */
    put_be32(req + pos, 400); pos += 4;                    /* max_wait_ms = 400 */
    put_be32(req + pos, 1); pos += 4;                      /* min_bytes = 1 */
    put_be32(req + pos, 65536); pos += 4;                  /* max_bytes = 64KB */
    req[pos++] = 0;                                        /* isolation_level = READ_UNCOMMITTED */

    put_be32(req + pos, 1); pos += 4;                      /* topics len = 1 */
    put_be16(req + pos, (uint16_t)topic_len); pos += 2;
    memcpy(req + pos, c->topic, topic_len); pos += topic_len;
    put_be32(req + pos, 1); pos += 4;                      /* partitions len = 1 */
    put_be32(req + pos, 0); pos += 4;                      /* partition = 0 */
    put_be64(req + pos, (uint64_t)c->next_offset); pos += 8;
    put_be32(req + pos, 65536); pos += 4;                  /* partition_max_bytes */
    put_be32(req, (uint32_t)(pos - 4));

    if (kconn_send_all(&c->conn, req, pos) != 0) {
        snprintf(err_buf, err_sz, "Fetch send failed");
        return -1;
    }
    if (kconn_recv_all(&c->conn, hdr, 4) != 0) {
        snprintf(err_buf, err_sz, "Fetch recv hdr failed");
        return -1;
    }
    resp_len = get_be32(hdr);
    if (resp_len < 12 || resp_len > KAFKA_FETCH_RESP_MAX) {
        snprintf(err_buf, err_sz, "Invalid FetchResponse size: %u", resp_len);
        return -1;
    }
    resp = (uint8_t *)malloc(resp_len);
    if (!resp) {
        snprintf(err_buf, err_sz, "OOM allocating FetchResponse");
        return -1;
    }
    if (kconn_recv_all(&c->conn, resp, resp_len) != 0) {
        free(resp);
        snprintf(err_buf, err_sz, "Fetch recv body failed");
        return -1;
    }

    pos = 0;
    corr_id = (int32_t)get_be32(resp + pos); pos += 4;
    if (corr_id != c->correlation_id) {
        free(resp);
        snprintf(err_buf, err_sz, "Fetch corr_id mismatch");
        return -1;
    }
    pos += 4; /* throttle_time_ms */
    t_cnt = get_be32(resp + pos); pos += 4;
    if (t_cnt < 1 || pos + 2 > resp_len) { free(resp); return 0; }
    rt_len = get_be16(resp + pos); pos += 2;
    if (pos + rt_len + 4 > resp_len) { free(resp); return 0; }
    pos += rt_len;
    p_cnt = get_be32(resp + pos); pos += 4;
    if (p_cnt < 1 || pos + 26 > resp_len) { free(resp); return 0; }
    pos += 4; /* partition */
    err_code = (int16_t)get_be16(resp + pos); pos += 2;
    if (err_code != 0) {
        free(resp);
        snprintf(err_buf, err_sz, "Fetch broker error_code=%d", (int)err_code);
        return -1;
    }
    pos += 8; /* high_watermark */
    pos += 8; /* last_stable_offset */
    aborted_cnt = (int32_t)get_be32(resp + pos); pos += 4;
    if (aborted_cnt > 0) {
        size_t skip = (size_t)aborted_cnt * 16;
        if (pos + skip > resp_len) { free(resp); return 0; }
        pos += skip;
    }
    if (pos + 4 > resp_len) { free(resp); return 0; }
    records_len = (int32_t)get_be32(resp + pos); pos += 4;
    if (records_len > 0 && pos + (size_t)records_len <= resp_len) {
        found = parse_record_batch_first(resp + pos, (size_t)records_len, c->next_offset, out_val, out_val_sz, out_offset, out_timestamp_ms);
        if (found == 1) {
            c->next_offset = *out_offset + 1;
        }
    }

    free(resp);
    return found > 0 ? 1 : 0;
}

#ifdef _WIN32
static DWORD WINAPI consumer_thread_main(LPVOID arg)
#else
static void *consumer_thread_main(void *arg)
#endif
{
    kafka_consumer_t *c = (kafka_consumer_t *)arg;

    for (;;) {
        int stopping;
        char err[256] = {0};
        char val[KAFKA_CONSUMER_MAX_VAL];
        int64_t off = 0;
        int64_t ts_ms = 0;
        int rc;

#ifdef _WIN32
        {
            int can_fetch, has_msg;
            EnterCriticalSection(&c->lock);
            can_fetch = c->can_fetch;
            has_msg = c->has_msg;
            stopping = c->stopping;
            c->stats.paused = !can_fetch;
            LeaveCriticalSection(&c->lock);

            if (stopping) break;
            if (!can_fetch || has_msg) {
                WaitForSingleObject(c->event_wake, 150);
                continue;
            }
        }
#else
        pthread_mutex_lock(&c->lock);
        while (!c->stopping && (!c->can_fetch || c->has_msg)) {
            c->stats.paused = !c->can_fetch;
            pthread_cond_wait(&c->cond_wake, &c->lock);
        }
        stopping = c->stopping;
        c->stats.paused = !c->can_fetch;
        pthread_mutex_unlock(&c->lock);

        if (stopping) break;
#endif

        if (!kconn_is_open(&c->conn)) {
            if (kconn_open(&c->conn, c->host, c->port, c->timeout_ms,
                           c->use_ssl, c->ssl_ca_file, c->ssl_cert_file,
                           c->ssl_key_file, c->ssl_key_password, c->ssl_insecure,
                           err, sizeof(err)) != 0) {
#ifdef _WIN32
                EnterCriticalSection(&c->lock);
                c->stats.errors++;
                copy_str(c->last_error, sizeof(c->last_error), err);
                LeaveCriticalSection(&c->lock);
#else
                pthread_mutex_lock(&c->lock);
                c->stats.errors++;
                copy_str(c->last_error, sizeof(c->last_error), err);
                pthread_mutex_unlock(&c->lock);
#endif
                ksleep_ms(1000);
                continue;
            }
        }

        if (!c->offset_initialized) {
            if (consumer_list_offset(c, err, sizeof(err)) != 0) {
                kconn_close(&c->conn);
#ifdef _WIN32
                EnterCriticalSection(&c->lock);
                c->stats.errors++;
                copy_str(c->last_error, sizeof(c->last_error), err);
                LeaveCriticalSection(&c->lock);
#else
                pthread_mutex_lock(&c->lock);
                c->stats.errors++;
                copy_str(c->last_error, sizeof(c->last_error), err);
                pthread_mutex_unlock(&c->lock);
#endif
                ksleep_ms(1000);
                continue;
            }
        }

        rc = consumer_fetch_one(c, val, sizeof(val), &off, &ts_ms, err, sizeof(err));
        if (rc == 1) {
#ifdef _WIN32
            EnterCriticalSection(&c->lock);
            copy_str(c->msg_val, sizeof(c->msg_val), val);
            c->msg_offset = off;
            c->msg_timestamp_ms = ts_ms;
            c->has_msg = 1;
            c->stats.fetched++;
            c->stats.next_offset = c->next_offset;
            c->last_error[0] = '\0';
            LeaveCriticalSection(&c->lock);
#else
            pthread_mutex_lock(&c->lock);
            copy_str(c->msg_val, sizeof(c->msg_val), val);
            c->msg_offset = off;
            c->msg_timestamp_ms = ts_ms;
            c->has_msg = 1;
            c->stats.fetched++;
            c->stats.next_offset = c->next_offset;
            c->last_error[0] = '\0';
            pthread_mutex_unlock(&c->lock);
#endif
        } else if (rc < 0) {
            kconn_close(&c->conn);
#ifdef _WIN32
            EnterCriticalSection(&c->lock);
            c->stats.errors++;
            copy_str(c->last_error, sizeof(c->last_error), err);
            LeaveCriticalSection(&c->lock);
#else
            pthread_mutex_lock(&c->lock);
            c->stats.errors++;
            copy_str(c->last_error, sizeof(c->last_error), err);
            pthread_mutex_unlock(&c->lock);
#endif
            ksleep_ms(800);
        } else {
            /* No new records yet; short idle before next poll */
            ksleep_ms(150);
        }
    }

    kconn_close(&c->conn);
#ifdef _WIN32
    return 0;
#else
    return NULL;
#endif
}

kafka_consumer_t *kafka_consumer_create(const kafka_config_t *cfg, const char *topic, int start_from_earliest) {
    kafka_consumer_t *c = (kafka_consumer_t *)calloc(1, sizeof(*c));
    if (!c) return NULL;

    kconn_init(&c->conn);
    parse_broker(cfg ? cfg->broker : NULL, c->host, sizeof(c->host), &c->port);
    copy_str(c->topic, sizeof(c->topic), (topic && topic[0]) ? topic : "spawn");
    copy_str(c->client_id, sizeof(c->client_id), (cfg && cfg->client_id && cfg->client_id[0]) ? cfg->client_id : "quake3-kafka-consumer");
    c->use_ssl = (cfg && cfg->use_ssl) ? 1 : 0;
    copy_str(c->ssl_ca_file, sizeof(c->ssl_ca_file), cfg ? cfg->ssl_ca_file : NULL);
    copy_str(c->ssl_cert_file, sizeof(c->ssl_cert_file), cfg ? cfg->ssl_cert_file : NULL);
    copy_str(c->ssl_key_file, sizeof(c->ssl_key_file), cfg ? cfg->ssl_key_file : NULL);
    copy_str(c->ssl_key_password, sizeof(c->ssl_key_password), cfg ? cfg->ssl_key_password : NULL);
    c->ssl_insecure = (cfg && cfg->ssl_insecure) ? 1 : 0;
    c->timeout_ms = (cfg && cfg->timeout_ms > 0) ? cfg->timeout_ms : 5000;
    c->start_from_earliest = start_from_earliest ? 1 : 0;
    c->can_fetch = 1;

#ifdef _WIN32
    {
        WSADATA wsa;
        if (WSAStartup(MAKEWORD(2, 2), &wsa) == 0) c->wsa_inited = 1;
    }
    InitializeCriticalSection(&c->lock);
    c->event_wake = CreateEventA(NULL, FALSE, FALSE, NULL);
    c->thread = CreateThread(NULL, 0, consumer_thread_main, c, 0, NULL);
    if (!c->thread) {
        CloseHandle(c->event_wake);
        DeleteCriticalSection(&c->lock);
        if (c->wsa_inited) WSACleanup();
        free(c);
        return NULL;
    }
#else
    pthread_mutex_init(&c->lock, NULL);
    pthread_cond_init(&c->cond_wake, NULL);
    if (pthread_create(&c->thread, NULL, consumer_thread_main, c) != 0) {
        pthread_cond_destroy(&c->cond_wake);
        pthread_mutex_destroy(&c->lock);
        free(c);
        return NULL;
    }
#endif
    return c;
}

void kafka_consumer_set_can_fetch(kafka_consumer_t *c, int can_fetch) {
    if (!c) return;
#ifdef _WIN32
    EnterCriticalSection(&c->lock);
    c->can_fetch = can_fetch ? 1 : 0;
    c->stats.paused = !c->can_fetch;
    if (c->can_fetch) SetEvent(c->event_wake);
    LeaveCriticalSection(&c->lock);
#else
    pthread_mutex_lock(&c->lock);
    c->can_fetch = can_fetch ? 1 : 0;
    c->stats.paused = !c->can_fetch;
    if (c->can_fetch) pthread_cond_signal(&c->cond_wake);
    pthread_mutex_unlock(&c->lock);
#endif
}

int kafka_consumer_poll(kafka_consumer_t *c, char *out_val, size_t out_val_sz, int64_t *out_offset, int64_t *out_timestamp_ms) {
    int got = 0;
    if (!c || !out_val || out_val_sz == 0) return 0;

#ifdef _WIN32
    EnterCriticalSection(&c->lock);
    if (c->has_msg) {
        copy_str(out_val, out_val_sz, c->msg_val);
        if (out_offset) *out_offset = c->msg_offset;
        if (out_timestamp_ms) *out_timestamp_ms = c->msg_timestamp_ms;
        c->has_msg = 0;
        got = 1;
        if (c->can_fetch) SetEvent(c->event_wake);
    }
    LeaveCriticalSection(&c->lock);
#else
    pthread_mutex_lock(&c->lock);
    if (c->has_msg) {
        copy_str(out_val, out_val_sz, c->msg_val);
        if (out_offset) *out_offset = c->msg_offset;
        if (out_timestamp_ms) *out_timestamp_ms = c->msg_timestamp_ms;
        c->has_msg = 0;
        got = 1;
        if (c->can_fetch) pthread_cond_signal(&c->cond_wake);
    }
    pthread_mutex_unlock(&c->lock);
#endif
    return got;
}

void kafka_consumer_destroy(kafka_consumer_t *c) {
    if (!c) return;
#ifdef _WIN32
    EnterCriticalSection(&c->lock);
    c->stopping = 1;
    SetEvent(c->event_wake);
    LeaveCriticalSection(&c->lock);

    WaitForSingleObject(c->thread, 2500);
    CloseHandle(c->thread);
    CloseHandle(c->event_wake);
    DeleteCriticalSection(&c->lock);
    if (c->wsa_inited) WSACleanup();
#else
    pthread_mutex_lock(&c->lock);
    c->stopping = 1;
    pthread_cond_broadcast(&c->cond_wake);
    pthread_mutex_unlock(&c->lock);

    pthread_join(c->thread, NULL);
    pthread_cond_destroy(&c->cond_wake);
    pthread_mutex_destroy(&c->lock);
#endif
    free(c);
}

void kafka_consumer_get_stats(kafka_consumer_t *c, kafka_consumer_stats_t *out) {
    if (!c || !out) return;
#ifdef _WIN32
    EnterCriticalSection(&c->lock);
    *out = c->stats;
    LeaveCriticalSection(&c->lock);
#else
    pthread_mutex_lock(&c->lock);
    *out = c->stats;
    pthread_mutex_unlock(&c->lock);
#endif
}

void kafka_consumer_last_error(kafka_consumer_t *c, char *buf, size_t buf_size) {
    if (!c || !buf || buf_size == 0) return;
#ifdef _WIN32
    EnterCriticalSection(&c->lock);
    copy_str(buf, buf_size, c->last_error);
    LeaveCriticalSection(&c->lock);
#else
    pthread_mutex_lock(&c->lock);
    copy_str(buf, buf_size, c->last_error);
    pthread_mutex_unlock(&c->lock);
#endif
}
