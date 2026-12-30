#define _POSIX_C_SOURCE 200809L

#include "sb_amqp.h"

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netdb.h>
#include <poll.h>
#include <proton/codec.h>
#include <proton/condition.h>
#include <proton/connection.h>
#include <proton/connection_driver.h>
#include <proton/delivery.h>
#include <proton/disposition.h>
#include <proton/event.h>
#include <proton/link.h>
#include <proton/message.h>
#include <proton/sasl.h>
#include <proton/session.h>
#include <proton/ssl.h>
#include <proton/terminus.h>
#include <proton/transport.h>
#include <proton/version.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <time.h>
#include <sys/types.h>
#include <unistd.h>

// ── Minimal growable byte buffer for JSON serialization ───────────────────────

typedef struct {
    char *data;
    size_t len;
    size_t cap;
    bool oom;
} sb_strbuf;

static void sb_sb_init(sb_strbuf *b, size_t initial) {
    b->data = (char *)malloc(initial > 0 ? initial : 256);
    b->len = 0;
    b->cap = b->data ? (initial > 0 ? initial : 256) : 0;
    b->oom = (b->data == NULL);
    if (b->data) b->data[0] = '\0';
}

static void sb_sb_free(sb_strbuf *b) {
    free(b->data);
    b->data = NULL;
    b->len = 0;
    b->cap = 0;
}

static void sb_sb_reserve(sb_strbuf *b, size_t extra) {
    if (b->oom) return;
    if (b->len + extra + 1 <= b->cap) return;
    size_t ncap = b->cap ? b->cap * 2 : 512;
    while (ncap < b->len + extra + 1) ncap *= 2;
    char *nd = (char *)realloc(b->data, ncap);
    if (!nd) {
        b->oom = true;
        return;
    }
    b->data = nd;
    b->cap = ncap;
}

static void sb_sb_append_len(sb_strbuf *b, const char *s, size_t n) {
    if (b->oom || !s || n == 0) return;
    sb_sb_reserve(b, n);
    if (b->oom) return;
    memcpy(b->data + b->len, s, n);
    b->len += n;
    b->data[b->len] = '\0';
}

static void sb_sb_append(sb_strbuf *b, const char *s) {
    if (!s) return;
    sb_sb_append_len(b, s, strlen(s));
}

static void sb_sb_append_char(sb_strbuf *b, char c) {
    sb_sb_append_len(b, &c, 1);
}

static void sb_sb_append_json_str_len(sb_strbuf *b, const char *s, size_t n) {
    sb_sb_append_char(b, '"');
    for (size_t i = 0; i < n; i++) {
        unsigned char c = (unsigned char)s[i];
        switch (c) {
            case '"':  sb_sb_append(b, "\\\""); break;
            case '\\': sb_sb_append(b, "\\\\"); break;
            case '\b': sb_sb_append(b, "\\b"); break;
            case '\f': sb_sb_append(b, "\\f"); break;
            case '\n': sb_sb_append(b, "\\n"); break;
            case '\r': sb_sb_append(b, "\\r"); break;
            case '\t': sb_sb_append(b, "\\t"); break;
            default:
                if (c < 0x20) {
                    char esc[8];
                    snprintf(esc, sizeof(esc), "\\u%04x", c);
                    sb_sb_append(b, esc);
                } else {
                    sb_sb_append_char(b, (char)c);
                }
                break;
        }
    }
    sb_sb_append_char(b, '"');
}

static void sb_sb_append_json_str(sb_strbuf *b, const char *s) {
    if (!s) {
        sb_sb_append(b, "\"\"");
        return;
    }
    sb_sb_append_json_str_len(b, s, strlen(s));
}

static int32_t write_buf_len(uint8_t *buf, size_t cap, uint32_t *out_len, const char *s, size_t n) {
    if (!buf || cap == 0 || !out_len || !s) return -1;
    if (n >= cap) n = cap - 1;
    memcpy(buf, s, n);
    buf[n] = '\0';
    *out_len = (uint32_t)n;
    return 0;
}

static int32_t write_err(uint8_t *buf, size_t cap, uint32_t *out_len, const char *msg) {
    if (buf && cap > 0 && out_len) {
        write_buf_len(buf, cap, out_len, msg ? msg : "unknown error", msg ? strlen(msg) : 13);
    }
    return -1;
}

// ── Time & POSIX socket helpers ───────────────────────────────────────────────

static int64_t now_ms(void) {
    struct timeval tv;
    gettimeofday(&tv, NULL);
    return (int64_t)tv.tv_sec * 1000LL + (int64_t)(tv.tv_usec / 1000);
}

static int connect_tcp_timeout(const char *host, uint16_t port, uint32_t timeout_ms, char *err, size_t err_cap) {
    char port_str[16];
    snprintf(port_str, sizeof(port_str), "%u", (unsigned)port);

    struct addrinfo hints;
    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;

    struct addrinfo *res = NULL;
    int gai = getaddrinfo(host, port_str, &hints, &res);
    if (gai != 0) {
        snprintf(err, err_cap, "DNS lookup failed for %s: %s", host, gai_strerror(gai));
        return -1;
    }

    int fd = -1;
    int last_errno = ECONNREFUSED;
    for (struct addrinfo *ai = res; ai != NULL; ai = ai->ai_next) {
        int s = socket(ai->ai_family, ai->ai_socktype, ai->ai_protocol);
        if (s < 0) {
            last_errno = errno;
            continue;
        }
        int flags = fcntl(s, F_GETFL, 0);
        if (flags >= 0) fcntl(s, F_SETFL, flags | O_NONBLOCK);

        int rc = connect(s, ai->ai_addr, ai->ai_addrlen);
        if (rc == 0) {
            fd = s;
            break;
        }
        if (errno == EINPROGRESS) {
            struct pollfd pfd;
            pfd.fd = s;
            pfd.events = POLLOUT;
            pfd.revents = 0;
            int pr = poll(&pfd, 1, (int)(timeout_ms > 0 ? timeout_ms : 5000));
            if (pr > 0) {
                int so_err = 0;
                socklen_t sl = sizeof(so_err);
                if (getsockopt(s, SOL_SOCKET, SO_ERROR, &so_err, &sl) == 0 && so_err == 0) {
                    fd = s;
                    break;
                }
                last_errno = so_err ? so_err : ECONNREFUSED;
            } else if (pr == 0) {
                last_errno = ETIMEDOUT;
            } else {
                last_errno = errno;
            }
        } else {
            last_errno = errno;
        }
        close(s);
    }
    freeaddrinfo(res);

    if (fd < 0) {
        snprintf(err, err_cap, "TCP connect to %s:%u failed: %s", host, (unsigned)port, strerror(last_errno));
    }
    return fd;
}

// ── Proton connection driver wrapper ──────────────────────────────────────────

typedef struct {
    int fd;
    pn_connection_driver_t driver;
    pn_ssl_domain_t *ssl_domain;
    int64_t deadline_ms;
    bool failed;
    char err[512];
} sb_amqp_ctx;

static int sb_ctx_open(
    sb_amqp_ctx *ctx,
    const char *host,
    uint16_t port,
    int32_t use_tls,
    uint32_t timeout_ms,
    char *err,
    size_t err_cap
) {
    memset(ctx, 0, sizeof(*ctx));
    ctx->fd = -1;
    ctx->deadline_ms = now_ms() + (int64_t)(timeout_ms > 0 ? timeout_ms : 10000);

    ctx->fd = connect_tcp_timeout(host, port, timeout_ms, err, err_cap);
    if (ctx->fd < 0) return -1;

    if (pn_connection_driver_init(&ctx->driver, NULL, NULL) != 0) {
        close(ctx->fd);
        ctx->fd = -1;
        snprintf(err, err_cap, "pn_connection_driver_init failed");
        return -1;
    }

    pn_connection_t *conn = ctx->driver.connection;
    pn_transport_t *transport = ctx->driver.transport;

    pn_connection_set_container(conn, "blood-servicebus-explorer");
    pn_connection_set_hostname(conn, host);
    pn_transport_set_idle_timeout(transport, 30000);

    // Azure Service Bus & Emulator both support SASL ANONYMOUS + CBS put-token.
    pn_sasl_t *sasl = pn_sasl(transport);
    pn_sasl_allowed_mechs(sasl, "ANONYMOUS");

    if (use_tls) {
        ctx->ssl_domain = pn_ssl_domain(PN_SSL_MODE_CLIENT);
        if (!ctx->ssl_domain) {
            snprintf(err, err_cap, "pn_ssl_domain allocation failed");
            pn_connection_driver_destroy(&ctx->driver);
            close(ctx->fd);
            ctx->fd = -1;
            return -1;
        }
        // Try standard system CA bundle on macOS / Linux.
        const char *ca_paths[] = {
            "/etc/ssl/cert.pem",
            "/etc/ssl/certs/ca-certificates.crt",
            "/opt/homebrew/etc/openssl@3/cert.pem",
            NULL
        };
        for (int i = 0; ca_paths[i] != NULL; i++) {
            if (access(ca_paths[i], R_OK) == 0) {
                pn_ssl_domain_set_trusted_ca_db(ctx->ssl_domain, ca_paths[i]);
                pn_ssl_domain_set_peer_authentication(ctx->ssl_domain, PN_SSL_VERIFY_PEER_NAME, ca_paths[i]);
                break;
            }
        }
        pn_ssl_t *ssl = pn_ssl(transport);
        if (pn_ssl_init(ssl, ctx->ssl_domain, NULL) != 0) {
            snprintf(err, err_cap, "TLS initialization failed");
            pn_ssl_domain_free(ctx->ssl_domain);
            ctx->ssl_domain = NULL;
            pn_connection_driver_destroy(&ctx->driver);
            close(ctx->fd);
            ctx->fd = -1;
            return -1;
        }
        pn_ssl_set_peer_hostname(ssl, host);
    }

    pn_connection_open(conn);
    return 0;
}

static void sb_ctx_close(sb_amqp_ctx *ctx) {
    if (ctx->fd >= 0) {
        pn_connection_driver_close(&ctx->driver);
        // Best-effort flush of close frame.
        pn_bytes_t wb = pn_connection_driver_write_buffer(&ctx->driver);
        if (wb.size > 0) {
            (void)send(ctx->fd, wb.start, wb.size, 0);
        }
        pn_connection_driver_destroy(&ctx->driver);
        close(ctx->fd);
        ctx->fd = -1;
    }
    if (ctx->ssl_domain) {
        pn_ssl_domain_free(ctx->ssl_domain);
        ctx->ssl_domain = NULL;
    }
}

// Pumps I/O once and returns 0 on progress, -1 on error/timeout.
static int sb_ctx_pump(sb_amqp_ctx *ctx) {
    if (ctx->failed) return -1;
    int64_t rem = ctx->deadline_ms - now_ms();
    if (rem <= 0) {
        ctx->failed = true;
        snprintf(ctx->err, sizeof(ctx->err), "AMQP operation timed out");
        return -1;
    }

    pn_bytes_t wb = pn_connection_driver_write_buffer(&ctx->driver);
    pn_rwbytes_t rb = pn_connection_driver_read_buffer(&ctx->driver);

    // Flush anything buffered immediately if possible.
    if (wb.size > 0) {
        ssize_t n = send(ctx->fd, wb.start, wb.size, 0);
        if (n > 0) {
            pn_connection_driver_write_done(&ctx->driver, (size_t)n);
            wb = pn_connection_driver_write_buffer(&ctx->driver);
        } else if (n < 0 && errno != EAGAIN && errno != EWOULDBLOCK) {
            ctx->failed = true;
            snprintf(ctx->err, sizeof(ctx->err), "AMQP send failed: %s", strerror(errno));
            return -1;
        }
    }

    struct pollfd pfd;
    pfd.fd = ctx->fd;
    pfd.events = 0;
    pfd.revents = 0;
    if (rb.size > 0) pfd.events |= POLLIN;
    if (wb.size > 0) pfd.events |= POLLOUT;

    int wait_ms = (rem > 250) ? 250 : (int)rem;
    int pr = poll(&pfd, 1, wait_ms);
    if (pr < 0) {
        if (errno == EINTR) return 0;
        ctx->failed = true;
        snprintf(ctx->err, sizeof(ctx->err), "poll failed: %s", strerror(errno));
        return -1;
    }
    if (pr == 0) return 0;

    if (pfd.revents & POLLIN) {
        rb = pn_connection_driver_read_buffer(&ctx->driver);
        if (rb.size > 0) {
            ssize_t n = recv(ctx->fd, rb.start, rb.size, 0);
            if (n > 0) {
                pn_connection_driver_read_done(&ctx->driver, (size_t)n);
            } else if (n == 0) {
                pn_connection_driver_read_close(&ctx->driver);
                ctx->failed = true;
                snprintf(ctx->err, sizeof(ctx->err), "remote closed AMQP connection");
                return -1;
            } else if (errno != EAGAIN && errno != EWOULDBLOCK) {
                ctx->failed = true;
                snprintf(ctx->err, sizeof(ctx->err), "AMQP recv failed: %s", strerror(errno));
                return -1;
            }
        }
    }
    if (pfd.revents & POLLOUT) {
        wb = pn_connection_driver_write_buffer(&ctx->driver);
        if (wb.size > 0) {
            ssize_t n = send(ctx->fd, wb.start, wb.size, 0);
            if (n > 0) {
                pn_connection_driver_write_done(&ctx->driver, (size_t)n);
            } else if (n < 0 && errno != EAGAIN && errno != EWOULDBLOCK) {
                ctx->failed = true;
                snprintf(ctx->err, sizeof(ctx->err), "AMQP send failed: %s", strerror(errno));
                return -1;
            }
        }
    }
    if (pfd.revents & (POLLERR | POLLHUP | POLLNVAL)) {
        if (!ctx->failed) {
            ctx->failed = true;
            snprintf(ctx->err, sizeof(ctx->err), "AMQP socket error/hangup");
        }
        return -1;
    }
    return 0;
}

static bool sb_check_remote_error(sb_amqp_ctx *ctx, pn_event_t *ev) {
    pn_event_type_t et = pn_event_type(ev);
    pn_condition_t *cond = NULL;
    if (et == PN_TRANSPORT_ERROR) {
        cond = pn_transport_condition(pn_event_transport(ev));
    } else if (et == PN_CONNECTION_REMOTE_CLOSE) {
        cond = pn_connection_remote_condition(pn_event_connection(ev));
    } else if (et == PN_SESSION_REMOTE_CLOSE) {
        cond = pn_session_remote_condition(pn_event_session(ev));
    } else if (et == PN_LINK_REMOTE_CLOSE) {
        cond = pn_link_remote_condition(pn_event_link(ev));
    }
    if (cond && pn_condition_is_set(cond)) {
        const char *name = pn_condition_get_name(cond);
        const char *desc = pn_condition_get_description(cond);
        ctx->failed = true;
        snprintf(ctx->err, sizeof(ctx->err), "%s: %s",
                 name ? name : "amqp-error", desc ? desc : "remote closed");
        return true;
    }
    return false;
}

static int sb_send_message_on_link(pn_link_t *sender, pn_message_t *msg, const char *tag_str) {
    size_t cap = 4096;
    char *buf = (char *)malloc(cap);
    if (!buf) return -1;
    int enc = PN_OVERFLOW;
    while (enc == PN_OVERFLOW) {
        size_t sz = cap;
        enc = pn_message_encode(msg, buf, &sz);
        if (enc == PN_OVERFLOW) {
            cap *= 2;
            char *nb = (char *)realloc(buf, cap);
            if (!nb) { free(buf); return -1; }
            buf = nb;
        } else if (enc == 0) {
            pn_delivery_t *dlv = pn_delivery(sender, pn_dtag(tag_str, strlen(tag_str)));
            pn_link_send(sender, buf, sz);
            pn_link_advance(sender);
            (void)dlv;
            free(buf);
            return 0;
        } else {
            free(buf);
            return -1;
        }
    }
    free(buf);
    return -1;
}

static pn_bytes_t sb_recv_delivery_bytes(pn_delivery_t *dlv, size_t *out_len) {
    pn_bytes_t res = {0, NULL};
    size_t pending = pn_delivery_pending(dlv);
    if (pending == 0) {
        *out_len = 0;
        return res;
    }
    char *buf = (char *)malloc(pending);
    if (!buf) return res;
    pn_link_t *link = pn_delivery_link(dlv);
    size_t got = 0;
    while (got < pending) {
        ssize_t n = pn_link_recv(link, buf + got, pending - got);
        if (n <= 0) break;
        got += (size_t)n;
    }
    res.start = buf;
    res.size = got;
    *out_len = got;
    return res;
}

// Performs CBS put-token on an already-open session (if sas_token is non-empty).
static int sb_cbs_auth(sb_amqp_ctx *ctx, pn_session_t *ssn, const char *host, const char *entity_path, const char *sas_token) {
    if (!sas_token || sas_token[0] == '\0') return 0;

    char reply_addr[128];
    snprintf(reply_addr, sizeof(reply_addr), "cbs-reply-%ld", (long)getpid());

    pn_link_t *cbs_tx = pn_sender(ssn, "cbs-sender");
    pn_terminus_set_address(pn_link_target(cbs_tx), "$cbs");
    pn_terminus_set_address(pn_link_source(cbs_tx), reply_addr);
    pn_link_open(cbs_tx);

    pn_link_t *cbs_rx = pn_receiver(ssn, "cbs-receiver");
    pn_terminus_set_address(pn_link_source(cbs_rx), "$cbs");
    pn_terminus_set_address(pn_link_target(cbs_rx), reply_addr);
    pn_link_flow(cbs_rx, 1);
    pn_link_open(cbs_rx);

    bool sent = false;
    bool authed = false;
    while (!authed && !ctx->failed) {
        pn_event_t *ev;
        while ((ev = pn_connection_driver_next_event(&ctx->driver)) != NULL) {
            if (sb_check_remote_error(ctx, ev)) return -1;
            pn_event_type_t et = pn_event_type(ev);
            if (!sent && et == PN_LINK_FLOW && pn_event_link(ev) == cbs_tx && pn_link_credit(cbs_tx) > 0) {
                pn_message_t *m = pn_message();
                pn_message_set_reply_to(m, reply_addr);
                char audience[512];
                snprintf(audience, sizeof(audience), "https://%s/%s", host, entity_path ? entity_path : "");
                pn_data_t *props = pn_message_properties(m);
                pn_data_put_map(props);
                pn_data_enter(props);
                pn_data_put_string(props, pn_bytes(9, "operation"));
                pn_data_put_string(props, pn_bytes(9, "put-token"));
                pn_data_put_string(props, pn_bytes(4, "type"));
                pn_data_put_string(props, pn_bytes(31, "servicebus.windows.net:sastoken"));
                pn_data_put_string(props, pn_bytes(4, "name"));
                pn_data_put_string(props, pn_bytes(strlen(audience), audience));
                pn_data_exit(props);
                pn_data_t *body = pn_message_body(m);
                pn_data_put_string(body, pn_bytes(strlen(sas_token), sas_token));
                if (sb_send_message_on_link(cbs_tx, m, "cbs1") != 0) {
                    pn_message_free(m);
                    snprintf(ctx->err, sizeof(ctx->err), "failed to encode CBS put-token");
                    return -1;
                }
                pn_message_free(m);
                sent = true;
            } else if (et == PN_DELIVERY && pn_event_link(ev) == cbs_rx) {
                pn_delivery_t *dlv = pn_event_delivery(ev);
                if (!pn_delivery_partial(dlv) && pn_delivery_readable(dlv)) {
                    size_t blen = 0;
                    pn_bytes_t raw = sb_recv_delivery_bytes(dlv, &blen);
                    pn_delivery_update(dlv, PN_ACCEPTED);
                    pn_delivery_settle(dlv);
                    if (raw.start) {
                        pn_message_t *resp = pn_message();
                        int rc = pn_message_decode(resp, raw.start, blen);
                        free((void *)raw.start);
                        if (rc == 0) {
                            int64_t status_code = 0;
                            pn_data_t *props = pn_message_properties(resp);
                            pn_data_rewind(props);
                            if (pn_data_next(props) && pn_data_type(props) == PN_MAP) {
                                pn_data_enter(props);
                                while (pn_data_next(props)) {
                                    if (pn_data_type(props) == PN_STRING) {
                                        pn_bytes_t k = pn_data_get_string(props);
                                        if (pn_data_next(props)) {
                                            if (k.size == 11 && strncmp(k.start, "status-code", 11) == 0) {
                                                status_code = pn_data_get_int(props);
                                            }
                                        }
                                    } else {
                                        pn_data_next(props);
                                    }
                                }
                                pn_data_exit(props);
                            }
                            pn_message_free(resp);
                            if (status_code >= 200 && status_code < 300) {
                                authed = true;
                            } else {
                                snprintf(ctx->err, sizeof(ctx->err), "CBS auth rejected with status %lld", (long long)status_code);
                                return -1;
                            }
                        } else {
                            pn_message_free(resp);
                            snprintf(ctx->err, sizeof(ctx->err), "CBS response decode failed");
                            return -1;
                        }
                    }
                }
            }
        }
        if (!authed && sb_ctx_pump(ctx) != 0) return -1;
    }

    pn_link_close(cbs_tx);
    pn_link_close(cbs_rx);
    return authed ? 0 : -1;
}

// ── Serialize a decoded pn_message_t to a JSON object ─────────────────────────

static void sb_append_pn_atom_as_json(sb_strbuf *out, pn_data_t *d) {
    switch (pn_data_type(d)) {
        case PN_STRING: {
            pn_bytes_t b = pn_data_get_string(d);
            sb_sb_append_json_str_len(out, b.start, b.size);
            break;
        }
        case PN_SYMBOL: {
            pn_bytes_t b = pn_data_get_symbol(d);
            sb_sb_append_json_str_len(out, b.start, b.size);
            break;
        }
        case PN_BINARY: {
            pn_bytes_t b = pn_data_get_binary(d);
            sb_sb_append_json_str_len(out, b.start, b.size);
            break;
        }
        case PN_BOOL:
            sb_sb_append(out, pn_data_get_bool(d) ? "true" : "false");
            break;
        case PN_INT: {
            char num[32];
            snprintf(num, sizeof(num), "%d", pn_data_get_int(d));
            sb_sb_append_json_str(out, num);
            break;
        }
        case PN_LONG: {
            char num[32];
            snprintf(num, sizeof(num), "%lld", (long long)pn_data_get_long(d));
            sb_sb_append_json_str(out, num);
            break;
        }
        case PN_ULONG: {
            char num[32];
            snprintf(num, sizeof(num), "%llu", (unsigned long long)pn_data_get_ulong(d));
            sb_sb_append_json_str(out, num);
            break;
        }
        case PN_DOUBLE: {
            char num[64];
            snprintf(num, sizeof(num), "%.6g", pn_data_get_double(d));
            sb_sb_append_json_str(out, num);
            break;
        }
        default:
            sb_sb_append(out, "\"\"");
            break;
    }
}

static void sb_append_id_atom(sb_strbuf *out, pn_atom_t a) {
    switch (a.type) {
        case PN_STRING:
            sb_sb_append_json_str_len(out, a.u.as_bytes.start, a.u.as_bytes.size);
            break;
        case PN_ULONG: {
            char num[32];
            snprintf(num, sizeof(num), "%llu", (unsigned long long)a.u.as_ulong);
            sb_sb_append_json_str(out, num);
            break;
        }
        default:
            sb_sb_append(out, "\"\"");
            break;
    }
}

static void sb_append_message_json(sb_strbuf *out, pn_message_t *msg) {
    uint64_t seq = 0;
    int64_t enqueued_ms = 0;

    pn_data_t *ann = pn_message_annotations(msg);
    pn_data_rewind(ann);
    if (pn_data_next(ann) && pn_data_type(ann) == PN_MAP) {
        pn_data_enter(ann);
        while (pn_data_next(ann)) {
            if (pn_data_type(ann) == PN_SYMBOL || pn_data_type(ann) == PN_STRING) {
                pn_bytes_t k = (pn_data_type(ann) == PN_SYMBOL) ? pn_data_get_symbol(ann) : pn_data_get_string(ann);
                if (pn_data_next(ann)) {
                    if (k.size == 21 && strncmp(k.start, "x-opt-sequence-number", 21) == 0) {
                        seq = (uint64_t)pn_data_get_long(ann);
                    } else if (k.size == 19 && strncmp(k.start, "x-opt-enqueued-time", 19) == 0) {
                        enqueued_ms = (int64_t)pn_data_get_timestamp(ann);
                    }
                }
            } else {
                pn_data_next(ann);
            }
        }
        pn_data_exit(ann);
    }

    char seq_buf[32];
    snprintf(seq_buf, sizeof(seq_buf), "%llu", (unsigned long long)seq);

    char enq_buf[64] = "";
    if (enqueued_ms > 0) {
        time_t secs = (time_t)(enqueued_ms / 1000);
        struct tm tm_utc;
        gmtime_r(&secs, &tm_utc);
        strftime(enq_buf, sizeof(enq_buf), "%Y-%m-%dT%H:%M:%SZ", &tm_utc);
    }

    // Extract DLQ reason/desc and custom application properties.
    char dlq_reason[256] = "";
    char dlq_desc[1024] = "";
    sb_strbuf props_json;
    sb_sb_init(&props_json, 256);
    sb_sb_append_char(&props_json, '[');
    bool first_prop = true;

    pn_data_t *props = pn_message_properties(msg);
    pn_data_rewind(props);
    if (pn_data_next(props) && pn_data_type(props) == PN_MAP) {
        pn_data_enter(props);
        while (pn_data_next(props)) {
            if (pn_data_type(props) == PN_STRING) {
                pn_bytes_t k = pn_data_get_string(props);
                if (pn_data_next(props)) {
                    if (k.size == 16 && strncmp(k.start, "DeadLetterReason", 16) == 0 && pn_data_type(props) == PN_STRING) {
                        pn_bytes_t v = pn_data_get_string(props);
                        size_t n = v.size < sizeof(dlq_reason) - 1 ? v.size : sizeof(dlq_reason) - 1;
                        memcpy(dlq_reason, v.start, n);
                        dlq_reason[n] = '\0';
                    } else if (k.size == 26 && strncmp(k.start, "DeadLetterErrorDescription", 26) == 0 && pn_data_type(props) == PN_STRING) {
                        pn_bytes_t v = pn_data_get_string(props);
                        size_t n = v.size < sizeof(dlq_desc) - 1 ? v.size : sizeof(dlq_desc) - 1;
                        memcpy(dlq_desc, v.start, n);
                        dlq_desc[n] = '\0';
                    } else {
                        if (!first_prop) sb_sb_append_char(&props_json, ',');
                        first_prop = false;
                        sb_sb_append(&props_json, "{\"key\":");
                        sb_sb_append_json_str_len(&props_json, k.start, k.size);
                        sb_sb_append(&props_json, ",\"value\":");
                        sb_append_pn_atom_as_json(&props_json, props);
                        sb_sb_append_char(&props_json, '}');
                    }
                }
            } else {
                pn_data_next(props);
            }
        }
        pn_data_exit(props);
    }
    sb_sb_append_char(&props_json, ']');

    // Emit message object
    sb_sb_append(out, "{\"sequence_number\":");
    sb_sb_append(out, seq_buf);
    sb_sb_append(out, ",\"message_id\":");
    sb_append_id_atom(out, pn_message_get_id(msg));
    sb_sb_append(out, ",\"correlation_id\":");
    sb_append_id_atom(out, pn_message_get_correlation_id(msg));
    sb_sb_append(out, ",\"session_id\":");
    sb_sb_append_json_str(out, pn_message_get_group_id(msg));
    sb_sb_append(out, ",\"content_type\":");
    sb_sb_append_json_str(out, pn_message_get_content_type(msg));
    sb_sb_append(out, ",\"subject\":");
    sb_sb_append_json_str(out, pn_message_get_subject(msg));
    char dc_buf[16];
    snprintf(dc_buf, sizeof(dc_buf), "%u", (unsigned)(pn_message_get_delivery_count(msg) + 1));
    sb_sb_append(out, ",\"delivery_count\":");
    sb_sb_append(out, dc_buf);
    sb_sb_append(out, ",\"enqueued_time_utc\":");
    sb_sb_append_json_str(out, enq_buf);
    sb_sb_append(out, ",\"dead_letter_reason\":");
    sb_sb_append_json_str(out, dlq_reason);
    sb_sb_append(out, ",\"dead_letter_error_description\":");
    sb_sb_append_json_str(out, dlq_desc);
    sb_sb_append(out, ",\"body\":");
    pn_data_t *body = pn_message_body(msg);
    pn_data_rewind(body);
    if (pn_data_next(body)) {
        sb_append_pn_atom_as_json(out, body);
    } else {
        sb_sb_append(out, "\"\"");
    }
    sb_sb_append(out, ",\"props\":");
    sb_sb_append_len(out, props_json.data, props_json.len);
    sb_sb_append_char(out, '}');
    sb_sb_free(&props_json);
}

// ── Public FFI functions ──────────────────────────────────────────────────────

int32_t sb_amqp_probe(uint8_t *out_buf, size_t out_cap, uint32_t *out_len) {
    char tmp[128];
    snprintf(tmp, sizeof(tmp), "qpid-proton %d.%d.%d",
             PN_VERSION_MAJOR, PN_VERSION_MINOR, PN_VERSION_POINT);
    return write_buf_len(out_buf, out_cap, out_len, tmp, strlen(tmp));
}

int32_t sb_amqp_peek(
    const char *host, uint16_t port, int32_t use_tls,
    const char *sas_token, const char *sas_key_name, const char *sas_key_value,
    const char *entity_path, int32_t is_dlq, uint64_t from_seq, uint32_t max_count,
    uint32_t timeout_ms, uint8_t *out_buf, size_t out_cap, uint32_t *out_len
) {
    (void)sas_key_name; (void)sas_key_value;
    if (!host || !entity_path || !out_buf || !out_len) {
        return write_err(out_buf, out_cap, out_len, "invalid arguments to sb_amqp_peek");
    }

    sb_amqp_ctx ctx;
    char err[512] = "";
    if (sb_ctx_open(&ctx, host, port, use_tls, timeout_ms, err, sizeof(err)) != 0) {
        return write_err(out_buf, out_cap, out_len, err);
    }

    pn_session_t *ssn = pn_session(ctx.driver.connection);
    pn_session_open(ssn);

    if (sb_cbs_auth(&ctx, ssn, host, entity_path, sas_token) != 0) {
        int32_t rc = write_err(out_buf, out_cap, out_len, ctx.err);
        sb_ctx_close(&ctx);
        return rc;
    }

    char mgmt_addr[512];
    if (is_dlq) {
        snprintf(mgmt_addr, sizeof(mgmt_addr), "%s/$DeadLetterQueue/$management", entity_path);
    } else {
        snprintf(mgmt_addr, sizeof(mgmt_addr), "%s/$management", entity_path);
    }
    char reply_addr[128];
    snprintf(reply_addr, sizeof(reply_addr), "mgmt-reply-%ld", (long)getpid());

    pn_link_t *tx = pn_sender(ssn, "mgmt-tx");
    pn_terminus_set_address(pn_link_target(tx), mgmt_addr);
    pn_terminus_set_address(pn_link_source(tx), reply_addr);
    pn_link_open(tx);

    pn_link_t *rx = pn_receiver(ssn, "mgmt-rx");
    pn_terminus_set_address(pn_link_source(rx), mgmt_addr);
    pn_terminus_set_address(pn_link_target(rx), reply_addr);
    pn_link_flow(rx, 1);
    pn_link_open(rx);

    sb_strbuf out;
    sb_sb_init(&out, 4096);
    sb_sb_append_char(&out, '[');
    bool sent = false;
    bool done = false;
    int32_t ret = -1;

    while (!done && !ctx.failed) {
        pn_event_t *ev;
        while ((ev = pn_connection_driver_next_event(&ctx.driver)) != NULL) {
            if (sb_check_remote_error(&ctx, ev)) break;
            pn_event_type_t et = pn_event_type(ev);
            if (!sent && et == PN_LINK_FLOW && pn_event_link(ev) == tx && pn_link_credit(tx) > 0) {
                pn_message_t *req = pn_message();
                pn_message_set_reply_to(req, reply_addr);
                pn_data_t *props = pn_message_properties(req);
                pn_data_put_map(props);
                pn_data_enter(props);
                pn_data_put_string(props, pn_bytes(9, "operation"));
                pn_data_put_string(props, pn_bytes(26, "com.microsoft:peek-message"));
                pn_data_exit(props);

                pn_data_t *body = pn_message_body(req);
                pn_data_put_map(body);
                pn_data_enter(body);
                pn_data_put_string(body, pn_bytes(20, "from-sequence-number"));
                pn_data_put_long(body, (int64_t)(from_seq == 0 ? 1 : from_seq));
                pn_data_put_string(body, pn_bytes(13, "message-count"));
                pn_data_put_int(body, (int32_t)(max_count == 0 ? 50 : max_count));
                pn_data_exit(body);

                if (sb_send_message_on_link(tx, req, "pk1") != 0) {
                    snprintf(ctx.err, sizeof(ctx.err), "failed to encode peek request");
                    ctx.failed = true;
                }
                pn_message_free(req);
                sent = true;
            } else if (et == PN_DELIVERY && pn_event_link(ev) == rx) {
                pn_delivery_t *dlv = pn_event_delivery(ev);
                if (!pn_delivery_partial(dlv) && pn_delivery_readable(dlv)) {
                    size_t blen = 0;
                    pn_bytes_t raw = sb_recv_delivery_bytes(dlv, &blen);
                    pn_delivery_update(dlv, PN_ACCEPTED);
                    pn_delivery_settle(dlv);
                    if (raw.start) {
                        pn_message_t *resp = pn_message();
                        if (pn_message_decode(resp, raw.start, blen) == 0) {
                            int32_t status_code = 0;
                            pn_data_t *rprops = pn_message_properties(resp);
                            pn_data_rewind(rprops);
                            if (pn_data_next(rprops) && pn_data_type(rprops) == PN_MAP) {
                                pn_data_enter(rprops);
                                while (pn_data_next(rprops)) {
                                    if (pn_data_type(rprops) == PN_STRING) {
                                        pn_bytes_t k = pn_data_get_string(rprops);
                                        if (pn_data_next(rprops) && k.size == 10 && strncmp(k.start, "statusCode", 10) == 0) {
                                            status_code = pn_data_get_int(rprops);
                                        }
                                    } else {
                                        pn_data_next(rprops);
                                    }
                                }
                                pn_data_exit(rprops);
                            }

                            if (status_code == 204) {
                                ret = 0;
                            } else if (status_code >= 200 && status_code < 300) {
                                pn_data_t *rb = pn_message_body(resp);
                                pn_data_rewind(rb);
                                bool first_msg = true;
                                if (pn_data_next(rb) && pn_data_type(rb) == PN_MAP) {
                                    pn_data_enter(rb);
                                    while (pn_data_next(rb)) {
                                        if (pn_data_type(rb) == PN_STRING) {
                                            pn_bytes_t k = pn_data_get_string(rb);
                                            if (pn_data_next(rb) && k.size == 8 && strncmp(k.start, "messages", 8) == 0 && pn_data_type(rb) == PN_LIST) {
                                                pn_data_enter(rb);
                                                while (pn_data_next(rb)) {
                                                    if (pn_data_type(rb) == PN_MAP) {
                                                        pn_data_enter(rb);
                                                        while (pn_data_next(rb)) {
                                                            if (pn_data_type(rb) == PN_STRING) {
                                                                pn_bytes_t mk = pn_data_get_string(rb);
                                                                if (pn_data_next(rb) && mk.size == 7 && strncmp(mk.start, "message", 7) == 0 && pn_data_type(rb) == PN_BINARY) {
                                                                    pn_bytes_t mb = pn_data_get_binary(rb);
                                                                    pn_message_t *inner = pn_message();
                                                                    if (pn_message_decode(inner, mb.start, mb.size) == 0) {
                                                                        if (!first_msg) sb_sb_append_char(&out, ',');
                                                                        first_msg = false;
                                                                        sb_append_message_json(&out, inner);
                                                                    }
                                                                    pn_message_free(inner);
                                                                }
                                                            } else {
                                                                pn_data_next(rb);
                                                            }
                                                        }
                                                        pn_data_exit(rb);
                                                    }
                                                }
                                                pn_data_exit(rb);
                                            }
                                        } else {
                                            pn_data_next(rb);
                                        }
                                    }
                                    pn_data_exit(rb);
                                }
                                ret = 0;
                            } else {
                                snprintf(ctx.err, sizeof(ctx.err), "peek management call returned status %d", status_code);
                            }
                        } else {
                            snprintf(ctx.err, sizeof(ctx.err), "failed to decode peek response");
                        }
                        pn_message_free(resp);
                        free((void *)raw.start);
                    }
                    done = true;
                }
            }
        }
        if (!done && sb_ctx_pump(&ctx) != 0) break;
    }

    sb_sb_append_char(&out, ']');
    sb_ctx_close(&ctx);

    if (ret == 0 && !out.oom) {
        int32_t rc = write_buf_len(out_buf, out_cap, out_len, out.data, out.len);
        sb_sb_free(&out);
        return rc;
    }
    sb_sb_free(&out);
    return write_err(out_buf, out_cap, out_len, ctx.err[0] ? ctx.err : "AMQP peek failed");
}

int32_t sb_amqp_send(
    const char *host, uint16_t port, int32_t use_tls,
    const char *sas_token, const char *sas_key_name, const char *sas_key_value,
    const char *entity_path, const char *message_id, const char *correlation_id,
    const char *session_id, const char *content_type, const char *body,
    size_t body_len, const char *props_json, uint32_t timeout_ms,
    uint8_t *err_buf, size_t err_cap, uint32_t *err_len
) {
    (void)sas_key_name; (void)sas_key_value; (void)props_json;
    if (!host || !entity_path || !err_buf || !err_len) {
        return write_err(err_buf, err_cap, err_len, "invalid arguments to sb_amqp_send");
    }

    sb_amqp_ctx ctx;
    char err[512] = "";
    if (sb_ctx_open(&ctx, host, port, use_tls, timeout_ms, err, sizeof(err)) != 0) {
        return write_err(err_buf, err_cap, err_len, err);
    }

    pn_session_t *ssn = pn_session(ctx.driver.connection);
    pn_session_open(ssn);

    if (sb_cbs_auth(&ctx, ssn, host, entity_path, sas_token) != 0) {
        int32_t rc = write_err(err_buf, err_cap, err_len, ctx.err);
        sb_ctx_close(&ctx);
        return rc;
    }

    pn_link_t *tx = pn_sender(ssn, "sb-tx");
    pn_terminus_set_address(pn_link_target(tx), entity_path);
    pn_link_open(tx);

    bool sent = false;
    bool settled = false;
    int32_t ret = -1;

    while (!settled && !ctx.failed) {
        pn_event_t *ev;
        while ((ev = pn_connection_driver_next_event(&ctx.driver)) != NULL) {
            if (sb_check_remote_error(&ctx, ev)) break;
            pn_event_type_t et = pn_event_type(ev);
            if (!sent && et == PN_LINK_FLOW && pn_event_link(ev) == tx && pn_link_credit(tx) > 0) {
                pn_message_t *m = pn_message();
                if (message_id && message_id[0]) {
                    pn_atom_t id = { .type = PN_STRING, .u.as_bytes = pn_bytes(strlen(message_id), message_id) };
                    pn_message_set_id(m, id);
                }
                if (correlation_id && correlation_id[0]) {
                    pn_atom_t cid = { .type = PN_STRING, .u.as_bytes = pn_bytes(strlen(correlation_id), correlation_id) };
                    pn_message_set_correlation_id(m, cid);
                }
                if (session_id && session_id[0]) pn_message_set_group_id(m, session_id);
                if (content_type && content_type[0]) pn_message_set_content_type(m, content_type);
                pn_message_set_inferred(m, true);
                pn_data_t *b = pn_message_body(m);
                pn_data_put_binary(b, pn_bytes(body_len, body ? body : ""));
                if (sb_send_message_on_link(tx, m, "snd1") != 0) {
                    snprintf(ctx.err, sizeof(ctx.err), "failed to encode AMQP send message");
                    ctx.failed = true;
                }
                pn_message_free(m);
                sent = true;
            } else if (sent && et == PN_DELIVERY && pn_event_link(ev) == tx) {
                pn_delivery_t *dlv = pn_event_delivery(ev);
                if (pn_delivery_updated(dlv)) {
                    uint64_t rs = pn_delivery_remote_state(dlv);
                    if (rs == PN_ACCEPTED) {
                        ret = 0;
                    } else {
                        snprintf(ctx.err, sizeof(ctx.err), "message rejected by broker (state=%llu)", (unsigned long long)rs);
                    }
                    pn_delivery_settle(dlv);
                    settled = true;
                }
            }
        }
        if (!settled && sb_ctx_pump(&ctx) != 0) break;
    }

    sb_ctx_close(&ctx);
    if (ret == 0) {
        *err_len = 0;
        err_buf[0] = '\0';
        return 0;
    }
    return write_err(err_buf, err_cap, err_len, ctx.err[0] ? ctx.err : "AMQP send failed");
}

int32_t sb_amqp_replay_dlq(
    const char *host, uint16_t port, int32_t use_tls,
    const char *sas_token, const char *sas_key_name, const char *sas_key_value,
    const char *entity_path, uint64_t target_seq, int32_t has_override,
    const char *override_message_id, const char *override_correlation_id,
    const char *override_session_id, const char *override_content_type,
    const char *override_body, size_t override_body_len,
    const char *override_props_json, uint32_t timeout_ms,
    uint8_t *err_buf, size_t err_cap, uint32_t *err_len
) {
    (void)sas_key_name; (void)sas_key_value; (void)override_props_json;
    if (!host || !entity_path || !err_buf || !err_len) {
        return write_err(err_buf, err_cap, err_len, "invalid arguments to sb_amqp_replay_dlq");
    }

    sb_amqp_ctx ctx;
    char err[512] = "";
    if (sb_ctx_open(&ctx, host, port, use_tls, timeout_ms, err, sizeof(err)) != 0) {
        return write_err(err_buf, err_cap, err_len, err);
    }

    pn_session_t *ssn = pn_session(ctx.driver.connection);
    pn_session_open(ssn);

    if (sb_cbs_auth(&ctx, ssn, host, entity_path, sas_token) != 0) {
        int32_t rc = write_err(err_buf, err_cap, err_len, ctx.err);
        sb_ctx_close(&ctx);
        return rc;
    }

    char dlq_addr[512];
    snprintf(dlq_addr, sizeof(dlq_addr), "%s/$DeadLetterQueue", entity_path);

    pn_link_t *rx = pn_receiver(ssn, "dlq-rx");
    pn_terminus_set_address(pn_link_source(rx), dlq_addr);
    pn_link_flow(rx, 50);
    pn_link_open(rx);

    pn_link_t *tx = pn_sender(ssn, "replay-tx");
    pn_terminus_set_address(pn_link_target(tx), entity_path);
    pn_link_open(tx);

    pn_delivery_t *matched_dlv = NULL;
    bool replayed_sent = false;
    bool done = false;
    int32_t ret = -1;

    while (!done && !ctx.failed) {
        pn_event_t *ev;
        while ((ev = pn_connection_driver_next_event(&ctx.driver)) != NULL) {
            if (sb_check_remote_error(&ctx, ev)) break;
            pn_event_type_t et = pn_event_type(ev);
            if (!replayed_sent && et == PN_DELIVERY && pn_event_link(ev) == rx) {
                pn_delivery_t *dlv = pn_event_delivery(ev);
                if (!pn_delivery_partial(dlv) && pn_delivery_readable(dlv)) {
                    size_t blen = 0;
                    pn_bytes_t raw = sb_recv_delivery_bytes(dlv, &blen);
                    if (raw.start) {
                        pn_message_t *msg = pn_message();
                        if (pn_message_decode(msg, raw.start, blen) == 0) {
                            uint64_t seq = 0;
                            pn_data_t *ann = pn_message_annotations(msg);
                            pn_data_rewind(ann);
                            if (pn_data_next(ann) && pn_data_type(ann) == PN_MAP) {
                                pn_data_enter(ann);
                                while (pn_data_next(ann)) {
                                    if (pn_data_type(ann) == PN_SYMBOL || pn_data_type(ann) == PN_STRING) {
                                        pn_bytes_t k = (pn_data_type(ann) == PN_SYMBOL) ? pn_data_get_symbol(ann) : pn_data_get_string(ann);
                                        if (pn_data_next(ann) && k.size == 21 && strncmp(k.start, "x-opt-sequence-number", 21) == 0) {
                                            seq = (uint64_t)pn_data_get_long(ann);
                                        }
                                    } else {
                                        pn_data_next(ann);
                                    }
                                }
                                pn_data_exit(ann);
                            }

                            if (seq == target_seq && pn_link_credit(tx) > 0) {
                                matched_dlv = dlv;
                                pn_message_t *out_m = pn_message();
                                pn_message_set_inferred(out_m, true);
                                if (has_override) {
                                    if (override_message_id && override_message_id[0]) {
                                        pn_atom_t id = { .type = PN_STRING, .u.as_bytes = pn_bytes(strlen(override_message_id), override_message_id) };
                                        pn_message_set_id(out_m, id);
                                    }
                                    if (override_correlation_id && override_correlation_id[0]) {
                                        pn_atom_t cid = { .type = PN_STRING, .u.as_bytes = pn_bytes(strlen(override_correlation_id), override_correlation_id) };
                                        pn_message_set_correlation_id(out_m, cid);
                                    }
                                    if (override_session_id && override_session_id[0]) pn_message_set_group_id(out_m, override_session_id);
                                    if (override_content_type && override_content_type[0]) pn_message_set_content_type(out_m, override_content_type);
                                    pn_data_put_binary(pn_message_body(out_m), pn_bytes(override_body_len, override_body ? override_body : ""));
                                } else {
                                    pn_message_set_id(out_m, pn_message_get_id(msg));
                                    pn_message_set_correlation_id(out_m, pn_message_get_correlation_id(msg));
                                    const char *gid = pn_message_get_group_id(msg);
                                    if (gid) pn_message_set_group_id(out_m, gid);
                                    const char *ct = pn_message_get_content_type(msg);
                                    if (ct) pn_message_set_content_type(out_m, ct);
                                    pn_data_copy(pn_message_body(out_m), pn_message_body(msg));
                                }
                                if (sb_send_message_on_link(tx, out_m, "rpl1") == 0) {
                                    replayed_sent = true;
                                } else {
                                    snprintf(ctx.err, sizeof(ctx.err), "failed to encode replayed message");
                                    ctx.failed = true;
                                }
                                pn_message_free(out_m);
                            } else {
                                pn_delivery_update(dlv, PN_RELEASED);
                                pn_delivery_settle(dlv);
                            }
                        }
                        pn_message_free(msg);
                        free((void *)raw.start);
                    }
                }
            } else if (replayed_sent && et == PN_DELIVERY && pn_event_link(ev) == tx) {
                pn_delivery_t *dlv = pn_event_delivery(ev);
                if (pn_delivery_updated(dlv)) {
                    if (pn_delivery_remote_state(dlv) == PN_ACCEPTED) {
                        if (matched_dlv) {
                            pn_delivery_update(matched_dlv, PN_ACCEPTED);
                            pn_delivery_settle(matched_dlv);
                        }
                        ret = 0;
                    } else {
                        if (matched_dlv) {
                            pn_delivery_update(matched_dlv, PN_RELEASED);
                            pn_delivery_settle(matched_dlv);
                        }
                        snprintf(ctx.err, sizeof(ctx.err), "replayed message rejected by broker");
                    }
                    pn_delivery_settle(dlv);
                    done = true;
                }
            }
        }
        if (!done && sb_ctx_pump(&ctx) != 0) break;
    }

    sb_ctx_close(&ctx);
    if (ret == 0) {
        *err_len = 0;
        err_buf[0] = '\0';
        return 0;
    }
    return write_err(err_buf, err_cap, err_len, ctx.err[0] ? ctx.err : "DLQ message not found or replay failed");
}
