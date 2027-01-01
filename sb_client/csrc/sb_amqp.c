#define _POSIX_C_SOURCE 200809L
#ifdef __APPLE__
#define _DARWIN_C_SOURCE  // SO_NOSIGPIPE is hidden by _POSIX_C_SOURCE
#endif

#include "sb_amqp.h"

#include <math.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "sb_os.h"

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

// Length of the UTF-8 sequence at `s`, or 0 when it is not valid.
static size_t sb_utf8_len(const char *s, size_t avail) {
    const unsigned char *u = (const unsigned char *)s;
    if (u[0] < 0x80) return 1;
    size_t n = u[0] >= 0xF0 ? 4 : u[0] >= 0xE0 ? 3 : 2;
    if (u[0] < 0xC2 || u[0] > 0xF4 || n > avail) return 0;
    for (size_t i = 1; i < n; i++) {
        if ((u[i] & 0xC0) != 0x80) return 0;
    }
    if ((u[0] == 0xE0 && u[1] < 0xA0) || (u[0] == 0xED && u[1] > 0x9F) ||
        (u[0] == 0xF0 && u[1] < 0x90) || (u[0] == 0xF4 && u[1] > 0x8F)) return 0;
    return n;
}

static bool sb_is_text(pn_bytes_t b) {
    for (size_t i = 0; i < b.size;) {
        size_t n = b.start[i] == '\0' ? 0 : sb_utf8_len(b.start + i, b.size - i);
        if (n == 0) return false;
        i += n;
    }
    return true;
}

// Invalid UTF-8 becomes U+FFFD: one bad byte would make the reader reject the whole document.
static void sb_sb_append_json_str_len(sb_strbuf *b, const char *s, size_t n) {
    sb_sb_append_char(b, '"');
    for (size_t i = 0; i < n; i++) {
        unsigned char c = (unsigned char)s[i];
        if (c >= 0x80) {
            size_t len = sb_utf8_len(s + i, n - i);
            if (len == 0) {
                sb_sb_append(b, "\\ufffd");
            } else {
                sb_sb_append_len(b, s + i, len);
                i += len - 1;
            }
            continue;
        }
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

static void sb_sb_append_json_base64(sb_strbuf *b, pn_bytes_t bytes) {
    static const char digits[] = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    const unsigned char *u = (const unsigned char *)bytes.start;
    sb_sb_append_char(b, '"');
    for (size_t i = 0; i < bytes.size; i += 3) {
        size_t have = bytes.size - i;
        uint32_t v = (uint32_t)u[i] << 16 | (have > 1 ? (uint32_t)u[i + 1] << 8 : 0) | (have > 2 ? u[i + 2] : 0);
        char quad[4] = {digits[v >> 18], digits[v >> 12 & 63],
                        have > 1 ? digits[v >> 6 & 63] : '=', have > 2 ? digits[v & 63] : '='};
        sb_sb_append_len(b, quad, sizeof(quad));
    }
    sb_sb_append_char(b, '"');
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

// ── Time & sockets ────────────────────────────────────────────────────────────

static int64_t now_ms(void) { return sb_os_now_ms(); }

static int connect_tcp_timeout(const char *host, uint16_t port, uint32_t timeout_ms, char *err, size_t err_cap) {
    char port_str[16];
    snprintf(port_str, sizeof(port_str), "%u", (unsigned)port);

    struct addrinfo hints;
    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;

    sb_os_start();
    struct addrinfo *res = NULL;
    int gai = getaddrinfo(host, port_str, &hints, &res);
    if (gai != 0) {
        snprintf(err, err_cap, "DNS lookup failed for %s: %s", host, gai_strerror(gai));
        return -1;
    }

    int fd = -1;
    int last_error = SB_ERR_REFUSED;
    int64_t deadline = now_ms() + (int64_t)(timeout_ms > 0 ? timeout_ms : 5000);
    for (struct addrinfo *ai = res; ai != NULL; ai = ai->ai_next) {
        int s = sb_os_socket(ai);
        if (s < 0) {
            last_error = sb_os_error();
            continue;
        }

        int rc = connect(s, ai->ai_addr, (socklen_t)ai->ai_addrlen);
        if (rc == 0) {
            fd = s;
            break;
        }
        if (sb_os_connecting(sb_os_error())) {
            struct pollfd pfd;
            pfd.fd = s;
            pfd.events = POLLOUT;
            pfd.revents = 0;
            int pr;
            do {
                int64_t left = deadline - now_ms();
                pr = sb_os_poll(&pfd, 1, left > 0 ? (int)left : 0);
            } while (pr < 0 && sb_os_interrupted(sb_os_error()));
            if (pr > 0) {
                int so_err = 0;
                socklen_t sl = sizeof(so_err);
                if (getsockopt(s, SOL_SOCKET, SO_ERROR, (void *)&so_err, &sl) == 0 && so_err == 0) {
                    fd = s;
                    break;
                }
                last_error = so_err ? so_err : SB_ERR_REFUSED;
            } else if (pr == 0) {
                last_error = SB_ERR_TIMED_OUT;
            } else {
                last_error = sb_os_error();
            }
        } else {
            last_error = sb_os_error();
        }
        sb_os_close(s);
    }
    freeaddrinfo(res);

    if (fd < 0) {
        snprintf(err, err_cap, "TCP connect to %s:%u failed: %s", host, (unsigned)port, sb_os_error_text(last_error));
    }
    return fd;
}

// ── Proton connection driver wrapper ──────────────────────────────────────────

typedef struct sb_amqp_ctx {
    // Another open connection, which waits while this one works.
    struct sb_amqp_ctx *idle;
    int fd;
    pn_connection_driver_t driver;
    pn_ssl_domain_t *ssl_domain;
    int64_t deadline_ms;
    int64_t answer_ms;  // Time allowed for each answer to a peek.
    uint64_t sent_count;  // Names the deliveries of sb_send_encoded.
    bool failed;
    bool busy;
    int64_t status;       // Of the last answer to a management request,
    char condition[64];  // and its error, when it has one.
    char err[512];
} sb_amqp_ctx;

static int sb_ctx_start_tls(sb_amqp_ctx *ctx, const char *host, char *err, size_t err_cap) {
    const char *ca = sb_os_trusted_roots();
    if (!ca) {
        snprintf(err, err_cap, "no CA certificates found on this computer, so the server cannot be verified. "
                 "On Linux, install the ca-certificates package");
        return -1;
    }
    ctx->ssl_domain = pn_ssl_domain(PN_SSL_MODE_CLIENT);
    if (!ctx->ssl_domain ||
        pn_ssl_domain_set_trusted_ca_db(ctx->ssl_domain, ca) != 0 ||
        pn_ssl_domain_set_peer_authentication(ctx->ssl_domain, PN_SSL_VERIFY_PEER_NAME, ca) != 0) {
        snprintf(err, err_cap, "could not set up TLS verification with %s", ca);
        return -1;
    }
    pn_ssl_t *ssl = pn_ssl(ctx->driver.transport);
    if (!ssl || pn_ssl_init(ssl, ctx->ssl_domain, NULL) != 0 || pn_ssl_set_peer_hostname(ssl, host) != 0) {
        snprintf(err, err_cap, "TLS initialization failed");
        return -1;
    }
    return 0;
}

static int sb_ctx_open_once(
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
    ctx->answer_ms = timeout_ms > 0 ? timeout_ms : 10000;
    ctx->deadline_ms = now_ms() + ctx->answer_ms;

    ctx->fd = connect_tcp_timeout(host, port, timeout_ms, err, err_cap);
    if (ctx->fd < 0) return -1;

    if (pn_connection_driver_init(&ctx->driver, NULL, NULL) != 0) {
        sb_os_close(ctx->fd);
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

    if (use_tls && sb_ctx_start_tls(ctx, host, err, err_cap) != 0) {
        pn_connection_driver_destroy(&ctx->driver);
        if (ctx->ssl_domain) pn_ssl_domain_free(ctx->ssl_domain);
        ctx->ssl_domain = NULL;
        sb_os_close(ctx->fd);
        ctx->fd = -1;
        return -1;
    }

    pn_connection_open(conn);
    return 0;
}

// Best-effort write of everything the driver has queued, independent of the operation deadline.
static void sb_ctx_flush(sb_amqp_ctx *ctx, int budget_ms) {
    int64_t end = now_ms() + budget_ms;
    for (;;) {
        while (pn_connection_driver_next_event(&ctx->driver) != NULL) {}
        pn_bytes_t wb = pn_connection_driver_write_buffer(&ctx->driver);
        if (wb.size == 0) return;
        sb_ssize n = send(ctx->fd, wb.start, wb.size, SB_SEND_FLAGS);
        if (n > 0) {
            pn_connection_driver_write_done(&ctx->driver, (size_t)n);
            continue;
        }
        int64_t rem = end - now_ms();
        if ((n < 0 && !sb_os_would_block(sb_os_error())) || rem <= 0) return;
        struct pollfd pfd = { .fd = ctx->fd, .events = POLLOUT, .revents = 0 };
        if (sb_os_poll(&pfd, 1, (int)rem) <= 0) return;
    }
}

static void sb_ctx_close(sb_amqp_ctx *ctx) {
    if (ctx->fd >= 0) {
        // pn_connection_driver_close discards queued output, so dispositions must be written first.
        pn_connection_close(ctx->driver.connection);
        sb_ctx_flush(ctx, 500);
        pn_connection_driver_close(&ctx->driver);
        pn_connection_driver_destroy(&ctx->driver);
        sb_os_close(ctx->fd);
        ctx->fd = -1;
    }
    if (ctx->ssl_domain) {
        pn_ssl_domain_free(ctx->ssl_domain);
        ctx->ssl_domain = NULL;
    }
}

// Sends the heartbeats of a connection that waits for another one, so that the service does not drop
// it, and takes in what the service sent. The events stay queued for its next use.
static void sb_ctx_keep_alive(sb_amqp_ctx *ctx) {
    if (ctx->failed) return;
    pn_transport_tick(ctx->driver.transport, now_ms());
    pn_bytes_t wb = pn_connection_driver_write_buffer(&ctx->driver);
    if (wb.size > 0) {
        sb_ssize n = send(ctx->fd, wb.start, wb.size, SB_SEND_FLAGS);
        if (n > 0) pn_connection_driver_write_done(&ctx->driver, (size_t)n);
    }
    pn_rwbytes_t rb = pn_connection_driver_read_buffer(&ctx->driver);
    struct pollfd pfd = { .fd = ctx->fd, .events = POLLIN, .revents = 0 };
    if (rb.size == 0 || sb_os_poll(&pfd, 1, 0) <= 0) return;
    sb_ssize n = recv(ctx->fd, rb.start, rb.size, 0);
    if (n > 0) {
        pn_connection_driver_read_done(&ctx->driver, (size_t)n);
    } else if (n == 0 || (!sb_os_would_block(sb_os_error()))) {
        pn_connection_driver_read_close(&ctx->driver);
        ctx->failed = true;
        snprintf(ctx->err, sizeof(ctx->err), "remote closed AMQP connection");
    }
}

// Pumps I/O once and returns 0 on progress, -1 on error/timeout.
static int sb_ctx_pump(sb_amqp_ctx *ctx) {
    if (ctx->failed) return -1;
    if (ctx->idle) sb_ctx_keep_alive(ctx->idle);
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
        sb_ssize n = send(ctx->fd, wb.start, wb.size, SB_SEND_FLAGS);
        if (n > 0) {
            pn_connection_driver_write_done(&ctx->driver, (size_t)n);
            wb = pn_connection_driver_write_buffer(&ctx->driver);
        } else if (n < 0 && !sb_os_would_block(sb_os_error())) {
            ctx->failed = true;
            snprintf(ctx->err, sizeof(ctx->err), "AMQP send failed: %s", sb_os_error_text(sb_os_error()));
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
    int pr = sb_os_poll(&pfd, 1, wait_ms);
    if (pr < 0) {
        if (sb_os_interrupted(sb_os_error())) return 0;
        ctx->failed = true;
        snprintf(ctx->err, sizeof(ctx->err), "poll failed: %s", sb_os_error_text(sb_os_error()));
        return -1;
    }
    if (pr == 0) return 0;

    if (pfd.revents & POLLIN) {
        rb = pn_connection_driver_read_buffer(&ctx->driver);
        if (rb.size > 0) {
            sb_ssize n = recv(ctx->fd, rb.start, rb.size, 0);
            if (n > 0) {
                pn_connection_driver_read_done(&ctx->driver, (size_t)n);
            } else if (n == 0) {
                pn_connection_driver_read_close(&ctx->driver);
                ctx->failed = true;
                snprintf(ctx->err, sizeof(ctx->err), "remote closed AMQP connection");
                return -1;
            } else if (!sb_os_would_block(sb_os_error())) {
                ctx->failed = true;
                snprintf(ctx->err, sizeof(ctx->err), "AMQP recv failed: %s", sb_os_error_text(sb_os_error()));
                return -1;
            }
        }
    }
    if (pfd.revents & POLLOUT) {
        wb = pn_connection_driver_write_buffer(&ctx->driver);
        if (wb.size > 0) {
            sb_ssize n = send(ctx->fd, wb.start, wb.size, SB_SEND_FLAGS);
            if (n > 0) {
                pn_connection_driver_write_done(&ctx->driver, (size_t)n);
            } else if (n < 0 && !sb_os_would_block(sb_os_error())) {
                ctx->failed = true;
                snprintf(ctx->err, sizeof(ctx->err), "AMQP send failed: %s", sb_os_error_text(sb_os_error()));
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

// Waits for the end of the TLS handshake, and leaves every event for the caller. False only when the
// certificate of the server was refused.
static bool sb_ctx_server_trusted(sb_amqp_ctx *ctx) {
    char protocol[32];
    pn_condition_t *cond = pn_transport_condition(ctx->driver.transport);
    while (!pn_condition_is_set(cond) &&
           !pn_ssl_get_protocol_name(pn_ssl(ctx->driver.transport), protocol, sizeof(protocol))) {
        if (sb_ctx_pump(ctx) != 0) break;
    }
    const char *text = pn_condition_is_set(cond) ? pn_condition_get_description(cond) : NULL;
    return !text || !strstr(text, "certificate verification error");
}

static int sb_ctx_open(
    sb_amqp_ctx *ctx,
    const char *host,
    uint16_t port,
    int32_t use_tls,
    uint32_t timeout_ms,
    char *err,
    size_t err_cap
) {
    int opened = sb_ctx_open_once(ctx, host, port, use_tls, timeout_ms, err, err_cap);
    if (opened != 0 || !use_tls || !sb_os_adds_roots_when_needed() || sb_ctx_server_trusted(ctx)) return opened;
    // The refused attempt made Windows fetch the root, if it knows it.
    sb_ctx_close(ctx);
    return sb_ctx_open_once(ctx, host, port, use_tls, timeout_ms, err, err_cap);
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

static pn_delivery_t *sb_last_sent(pn_link_t *tx) {
    pn_delivery_t *last = pn_unsettled_head(tx);
    while (last && pn_unsettled_next(last)) last = pn_unsettled_next(last);
    return last;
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
        sb_ssize n = pn_link_recv(link, buf + got, pending - got);
        if (n <= 0) break;
        got += (size_t)n;
    }
    res.start = buf;
    res.size = got;
    *out_len = got;
    return res;
}

// Discards what has arrived of the current message of `rx`.
static void sb_drop_bytes(pn_link_t *rx) {
    char scrap[4096];
    while (pn_link_recv(rx, scrap, sizeof(scrap)) > 0) {}
}

// Adds what has arrived of `dlv`, the current message of its link, to `arriving`, and returns whether that is all of it. Proton ends
// the connection when it has to hold more than 4 MiB, so a large message cannot wait until it is
// complete.
static bool sb_take_bytes(sb_strbuf *arriving, pn_delivery_t *dlv) {
    pn_link_t *rx = pn_delivery_link(dlv);
    size_t pending = pn_delivery_pending(dlv);
    sb_sb_reserve(arriving, pending);
    if (arriving->oom) {
        sb_drop_bytes(rx);
    } else if (pending > 0) {
        sb_ssize n = pn_link_recv(rx, arriving->data + arriving->len, pending);
        if (n > 0) arriving->len += (size_t)n;
    }
    return !pn_delivery_partial(dlv);
}

// Moves past the messages that have arrived, without looking at them.
static void sb_skip_arrivals(pn_link_t *rx) {
    pn_delivery_t *d;
    while ((d = pn_link_current(rx)) != NULL && !pn_delivery_partial(d)) pn_link_advance(rx);
    if (d) sb_drop_bytes(rx);
}

static bool sb_decode_arrived(sb_strbuf *arriving, pn_message_t *msg) {
    bool decoded = !arriving->oom && arriving->len > 0 && pn_message_decode(msg, arriving->data, arriving->len) == 0;
    sb_sb_free(arriving);
    arriving->oom = false;
    return decoded;
}

// ── Management and CBS responses ──────────────────────────────────────────────

static bool sb_bytes_eq(pn_bytes_t b, const char *s) {
    return b.size == strlen(s) && memcmp(b.start, s, b.size) == 0;
}

static bool sb_next_map_entry(pn_data_t *d, pn_bytes_t *key) {
    while (pn_data_next(d)) {
        pn_type_t t = pn_data_type(d);
        bool named = t == PN_SYMBOL || t == PN_STRING;
        if (named) *key = (t == PN_SYMBOL) ? pn_data_get_symbol(d) : pn_data_get_string(d);
        if (!pn_data_next(d)) return false;
        if (named) return true;
    }
    return false;
}

static int64_t sb_get_integer(pn_data_t *d) {
    switch (pn_data_type(d)) {
        case PN_INT: return pn_data_get_int(d);
        case PN_UINT: return pn_data_get_uint(d);
        case PN_LONG: return pn_data_get_long(d);
        case PN_ULONG: return (int64_t)pn_data_get_ulong(d);
        case PN_SHORT: return pn_data_get_short(d);
        case PN_USHORT: return pn_data_get_ushort(d);
        default: return 0;
    }
}

// `$cbs` and `$management` spell the key differently.
static int64_t sb_response_status(pn_message_t *resp) {
    int64_t status = 0;
    pn_data_t *p = pn_message_properties(resp);
    pn_data_rewind(p);
    if (pn_data_next(p) && pn_data_type(p) == PN_MAP) {
        pn_bytes_t key;
        pn_data_enter(p);
        while (sb_next_map_entry(p, &key)) {
            if (sb_bytes_eq(key, "statusCode") || sb_bytes_eq(key, "status-code")) status = sb_get_integer(p);
        }
        pn_data_exit(p);
    }
    return status;
}

// `$cbs` and `$management` spell the keys differently. Without the entry, `out` stays as it is.
static void sb_response_text(pn_message_t *resp, const char *name, const char *other_name, char *out, size_t cap) {
    pn_data_t *p = pn_message_properties(resp);
    pn_data_rewind(p);
    if (!pn_data_next(p) || pn_data_type(p) != PN_MAP) return;
    pn_bytes_t key;
    pn_data_enter(p);
    while (sb_next_map_entry(p, &key)) {
        if (!sb_bytes_eq(key, name) && !sb_bytes_eq(key, other_name)) continue;
        pn_type_t type = pn_data_type(p);
        if (type != PN_STRING && type != PN_SYMBOL) continue;
        pn_bytes_t text = type == PN_STRING ? pn_data_get_string(p) : pn_data_get_symbol(p);
        if (text.size > 0) snprintf(out, cap, "%.*s", (int)text.size, text.start);
    }
    pn_data_exit(p);
}

// Operations run on several threads, so the process ID alone does not tell replies apart.
static void sb_reply_address(char *out, size_t cap, const char *kind) {
    static atomic_uint_fast64_t next = 1;
    snprintf(out, cap, "%s-reply-%ld-%llu", kind, sb_os_process_id(), (unsigned long long)atomic_fetch_add(&next, 1));
}

// A token that BusMender signed says so; any other one came from Microsoft Entra.
static const char *sb_token_type(const char *token) {
    return strncmp(token, "SharedAccessSignature ", 22) == 0 ? "servicebus.windows.net:sastoken" : "jwt";
}

typedef struct {
    const char *entity_path;
    const char *token;  // Empty when none is needed.
} sb_grant;

static int sb_send_token(sb_amqp_ctx *ctx, pn_link_t *tx, const char *reply_addr, const char *host, const sb_grant *g, size_t index) {
    pn_message_t *m = pn_message();
    pn_message_set_reply_to(m, reply_addr);
    char audience[512];
    snprintf(audience, sizeof(audience), "https://%s/%s", host, g->entity_path ? g->entity_path : "");
    pn_data_t *props = pn_message_properties(m);
    pn_data_put_map(props);
    pn_data_enter(props);
    pn_data_put_string(props, pn_bytes(9, "operation"));
    pn_data_put_string(props, pn_bytes(9, "put-token"));
    pn_data_put_string(props, pn_bytes(4, "type"));
    const char *type = sb_token_type(g->token);
    pn_data_put_string(props, pn_bytes(strlen(type), type));
    pn_data_put_string(props, pn_bytes(4, "name"));
    pn_data_put_string(props, pn_bytes(strlen(audience), audience));
    pn_data_exit(props);
    pn_data_put_string(pn_message_body(m), pn_bytes(strlen(g->token), g->token));
    char tag[24];
    snprintf(tag, sizeof(tag), "cbs%zu", index);
    int rc = sb_send_message_on_link(tx, m, tag);
    pn_message_free(m);
    if (rc != 0) snprintf(ctx->err, sizeof(ctx->err), "failed to encode CBS put-token");
    return rc;
}

static int sb_check_token_answer(sb_amqp_ctx *ctx, pn_delivery_t *dlv, const sb_grant *g) {
    size_t len = 0;
    pn_bytes_t raw = sb_recv_delivery_bytes(dlv, &len);
    pn_delivery_update(dlv, PN_ACCEPTED);
    pn_delivery_settle(dlv);
    pn_message_t *resp = pn_message();
    int rc = -1;
    if (!raw.start || pn_message_decode(resp, raw.start, len) != 0) {
        snprintf(ctx->err, sizeof(ctx->err), "CBS response decode failed");
    } else {
        int64_t status = sb_response_status(resp);
        if (status >= 200 && status < 300) {
            rc = 0;
        } else if (status == 404) {
            snprintf(ctx->err, sizeof(ctx->err), "there is no '%s' in this namespace", g->entity_path);
        } else {
            snprintf(ctx->err, sizeof(ctx->err), "CBS auth rejected with status %lld", (long long)status);
        }
    }
    pn_message_free(resp);
    free((void *)raw.start);
    return rc;
}

// Performs CBS put-token for each grant that has a token. All of them share one pair of links, as
// Service Bus allows only one per connection.
static int sb_cbs_auth(sb_amqp_ctx *ctx, pn_session_t *ssn, const char *host, const sb_grant *grants, size_t count) {
    size_t at = 0;
    while (at < count && (!grants[at].token || !grants[at].token[0])) at++;
    if (at == count) return 0;

    char reply_addr[128];
    sb_reply_address(reply_addr, sizeof(reply_addr), "cbs");
    pn_link_t *tx = pn_sender(ssn, "cbs-sender");
    pn_terminus_set_address(pn_link_target(tx), "$cbs");
    pn_terminus_set_address(pn_link_source(tx), reply_addr);
    pn_link_open(tx);

    pn_link_t *rx = pn_receiver(ssn, "cbs-receiver");
    pn_terminus_set_address(pn_link_source(rx), "$cbs");
    pn_terminus_set_address(pn_link_target(rx), reply_addr);
    pn_link_flow(rx, 1);
    pn_link_open(rx);

    bool sent = false;
    while (at < count) {
        pn_event_t *ev;
        while (at < count && (ev = pn_connection_driver_next_event(&ctx->driver)) != NULL) {
            if (sb_check_remote_error(ctx, ev)) return -1;
            if (pn_event_type(ev) != PN_DELIVERY || pn_event_link(ev) != rx) continue;
            pn_delivery_t *dlv = pn_event_delivery(ev);
            if (pn_delivery_partial(dlv) || !pn_delivery_readable(dlv)) continue;
            if (sb_check_token_answer(ctx, dlv, &grants[at]) != 0) return -1;
            do at++; while (at < count && (!grants[at].token || !grants[at].token[0]));
            sent = false;
            if (at < count) pn_link_flow(rx, 1);
        }
        if (at < count && !sent && pn_link_credit(tx) > 0) {
            if (sb_send_token(ctx, tx, reply_addr, host, &grants[at], at) != 0) return -1;
            sent = true;
        }
        if (at < count && sb_ctx_pump(ctx) != 0) return -1;
    }

    pn_link_close(tx);
    pn_link_close(rx);
    return 0;
}

// ── Serialize a decoded pn_message_t to a JSON object ─────────────────────────

static void sb_format_utc(char *out, size_t cap, int64_t ms) {
    time_t secs = (time_t)(ms / 1000);
    struct tm tm_utc;
    out[0] = '\0';
    if (sb_os_utc(&secs, &tm_utc)) strftime(out, cap, "%Y-%m-%dT%H:%M:%SZ", &tm_utc);
}

// Shortest decimal text that reads back as the same number. A whole one keeps a decimal, as `5` would
// be sent as an integer again.
static void sb_format_real(char *out, size_t cap, double v, bool single) {
    int max = single ? 9 : 17;
    for (int digits = single ? 6 : 15; digits <= max; digits++) {
        snprintf(out, cap, "%.*g", digits, v);
        if (single ? strtof(out, NULL) == (float)v : strtod(out, NULL) == v) break;
    }
    size_t n = strlen(out);
    if (strspn(out, "-0123456789") == n) snprintf(out + n, cap - n, ".0");
}

static size_t sb_encode_utf8(uint32_t c, char out[4]) {
    if (c < 0x80) { out[0] = (char)c; return 1; }
    if (c < 0x800) {
        out[0] = (char)(0xC0 | c >> 6);
        out[1] = (char)(0x80 | (c & 63));
        return 2;
    }
    if (c < 0x10000) {
        out[0] = (char)(0xE0 | c >> 12);
        out[1] = (char)(0x80 | (c >> 6 & 63));
        out[2] = (char)(0x80 | (c & 63));
        return 3;
    }
    out[0] = (char)(0xF0 | c >> 18);
    out[1] = (char)(0x80 | (c >> 12 & 63));
    out[2] = (char)(0x80 | (c >> 6 & 63));
    out[3] = (char)(0x80 | (c & 63));
    return 4;
}

// Writes any scalar as a JSON string, which is the only value type the reader accepts.
static void sb_append_atom(sb_strbuf *out, pn_atom_t a) {
    char text[64] = "";
    switch (a.type) {
        case PN_STRING:
        case PN_SYMBOL:
            sb_sb_append_json_str_len(out, a.u.as_bytes.start, a.u.as_bytes.size);
            return;
        case PN_BINARY:
            if (sb_is_text(a.u.as_bytes)) sb_sb_append_json_str_len(out, a.u.as_bytes.start, a.u.as_bytes.size);
            else sb_sb_append_json_base64(out, a.u.as_bytes);
            return;
        case PN_CHAR:
            sb_sb_append_json_str_len(out, text, sb_encode_utf8(a.u.as_char, text));
            return;
        case PN_NULL: break;
        case PN_BOOL: snprintf(text, sizeof(text), "%s", a.u.as_bool ? "true" : "false"); break;
        case PN_UBYTE: snprintf(text, sizeof(text), "%u", (unsigned)a.u.as_ubyte); break;
        case PN_BYTE: snprintf(text, sizeof(text), "%d", (int)a.u.as_byte); break;
        case PN_USHORT: snprintf(text, sizeof(text), "%u", (unsigned)a.u.as_ushort); break;
        case PN_SHORT: snprintf(text, sizeof(text), "%d", (int)a.u.as_short); break;
        case PN_UINT: snprintf(text, sizeof(text), "%u", (unsigned)a.u.as_uint); break;
        case PN_INT: snprintf(text, sizeof(text), "%d", (int)a.u.as_int); break;
        case PN_ULONG: snprintf(text, sizeof(text), "%llu", (unsigned long long)a.u.as_ulong); break;
        case PN_LONG: snprintf(text, sizeof(text), "%lld", (long long)a.u.as_long); break;
        case PN_FLOAT: sb_format_real(text, sizeof(text), a.u.as_float, true); break;
        case PN_DOUBLE: sb_format_real(text, sizeof(text), a.u.as_double, false); break;
        case PN_TIMESTAMP: sb_format_utc(text, sizeof(text), a.u.as_timestamp); break;
        case PN_UUID: {
            char *w = text;
            for (int i = 0; i < 16; i++) {
                if (i == 4 || i == 6 || i == 8 || i == 10) *w++ = '-';
                w += snprintf(w, 3, "%02x", (unsigned)(unsigned char)a.u.as_uuid.bytes[i]);
            }
            break;
        }
        default: snprintf(text, sizeof(text), "(%s)", pn_type_name(a.type)); break;
    }
    sb_sb_append_json_str(out, text);
}

// "number", "bool" or "other"; NULL for text.
static const char *sb_kind_of(pn_atom_t a) {
    switch (a.type) {
        case PN_STRING: case PN_SYMBOL: case PN_CHAR: return NULL;
        case PN_BOOL: return "bool";
        case PN_UBYTE: case PN_BYTE: case PN_USHORT: case PN_SHORT: case PN_UINT: case PN_INT: case PN_LONG: return "number";
        // The others of these are numbers that cannot be sent.
        case PN_ULONG: return a.u.as_ulong <= INT64_MAX ? "number" : "other";
        case PN_FLOAT: return isfinite(a.u.as_float) ? "number" : "other";
        case PN_DOUBLE: return isfinite(a.u.as_double) ? "number" : "other";
        default: return "other";
    }
}

static void sb_append_amqp_value(sb_strbuf *out, pn_data_t *d) {
    for (size_t cap = 1024; cap <= 1024 * 1024; cap *= 4) {
        char *text = (char *)malloc(cap);
        if (!text) break;
        size_t n = cap;
        int rc = pn_data_format(d, text, &n);
        if (rc == 0) sb_sb_append_json_str_len(out, text, n);
        free(text);
        if (rc == 0) return;
        if (rc != PN_OVERFLOW) break;
    }
    sb_sb_append_json_str(out, "(AMQP value too large to show)");
}

static void sb_append_body(sb_strbuf *out, pn_data_t *body) {
    pn_data_rewind(body);
    bool present = pn_data_next(body);
    pn_type_t type = present ? pn_data_type(body) : PN_NULL;
    if (type == PN_BINARY && !sb_is_text(pn_data_get_binary(body))) {
        sb_sb_append(out, ",\"body_format\":\"binary\",\"body\":");
        sb_sb_append_json_base64(out, pn_data_get_binary(body));
    } else if (!present || type == PN_NULL || type == PN_BINARY || type == PN_STRING) {
        sb_sb_append(out, ",\"body\":");
        sb_append_atom(out, present ? pn_data_get_atom(body) : (pn_atom_t){.type = PN_NULL});
    } else {
        sb_sb_append(out, ",\"body_format\":\"amqp-value\",\"body\":");
        sb_append_amqp_value(out, body);
    }
}

enum { SB_STATE_DEFERRED = 1, SB_STATE_SCHEDULED = 2 };

static void sb_append_message_json(sb_strbuf *out, pn_message_t *msg) {
    uint64_t seq = 0;
    int64_t enqueued_ms = 0;
    int64_t scheduled_ms = 0;
    int64_t state = 0;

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
                    } else if (sb_bytes_eq(k, "x-opt-scheduled-enqueue-time")) {
                        scheduled_ms = (int64_t)pn_data_get_timestamp(ann);
                    } else if (sb_bytes_eq(k, "x-opt-message-state")) {
                        state = sb_get_integer(ann);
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
    if (enqueued_ms > 0) sb_format_utc(enq_buf, sizeof(enq_buf), enqueued_ms);
    // A message keeps its scheduled time after it became active, so only the state tells.
    char sched_buf[64] = "";
    if (state == SB_STATE_SCHEDULED) sb_format_utc(sched_buf, sizeof(sched_buf), scheduled_ms);

    // Extract DLQ reason/desc and custom application properties.
    pn_atom_t dlq_reason = {.type = PN_NULL};
    pn_atom_t dlq_desc = {.type = PN_NULL};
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
                    if (sb_bytes_eq(k, "DeadLetterReason")) {
                        dlq_reason = pn_data_get_atom(props);
                    } else if (sb_bytes_eq(k, "DeadLetterErrorDescription")) {
                        dlq_desc = pn_data_get_atom(props);
                    } else {
                        if (!first_prop) sb_sb_append_char(&props_json, ',');
                        first_prop = false;
                        sb_sb_append(&props_json, "{\"key\":");
                        sb_sb_append_json_str_len(&props_json, k.start, k.size);
                        sb_sb_append(&props_json, ",\"value\":");
                        sb_append_atom(&props_json, pn_data_get_atom(props));
                        const char *kind = sb_kind_of(pn_data_get_atom(props));
                        if (kind) {
                            sb_sb_append(&props_json, ",\"kind\":");
                            sb_sb_append_json_str(&props_json, kind);
                        }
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
    sb_append_atom(out, pn_message_get_id(msg));
    sb_sb_append(out, ",\"correlation_id\":");
    sb_append_atom(out, pn_message_get_correlation_id(msg));
    sb_sb_append(out, ",\"session_id\":");
    sb_sb_append_json_str(out, pn_message_get_group_id(msg));
    sb_sb_append(out, ",\"content_type\":");
    sb_sb_append_json_str(out, pn_message_get_content_type(msg));
    sb_sb_append(out, ",\"subject\":");
    sb_sb_append_json_str(out, pn_message_get_subject(msg));
    char dc_buf[16];
    snprintf(dc_buf, sizeof(dc_buf), "%u", (unsigned)pn_message_get_delivery_count(msg));
    sb_sb_append(out, ",\"delivery_count\":");
    sb_sb_append(out, dc_buf);
    sb_sb_append(out, ",\"enqueued_time_utc\":");
    sb_sb_append_json_str(out, enq_buf);
    char ms_buf[32];
    snprintf(ms_buf, sizeof(ms_buf), "%lld", enqueued_ms > 0 ? (long long)enqueued_ms : 0);
    sb_sb_append(out, ",\"enqueued_ms\":");
    sb_sb_append(out, ms_buf);
    sb_sb_append(out, ",\"scheduled_for_utc\":");
    sb_sb_append_json_str(out, sched_buf);
    if (state == SB_STATE_DEFERRED) sb_sb_append(out, ",\"deferred\":true");
    sb_sb_append(out, ",\"dead_letter_reason\":");
    sb_append_atom(out, dlq_reason);
    sb_sb_append(out, ",\"dead_letter_error_description\":");
    sb_append_atom(out, dlq_desc);
    sb_append_body(out, pn_message_body(msg));
    sb_sb_append(out, ",\"props\":");
    sb_sb_append_len(out, props_json.data, props_json.len);
    sb_sb_append_char(out, '}');
    sb_sb_free(&props_json);
}

// ── Sessions ──────────────────────────────────────────────────────────────────

// Next-available links in a row that gave no message before the client gives up. A session whose
// messages are all deferred may be offered again and again.
enum { SB_FRUITLESS_SESSIONS = 3 };

static const char SB_SESSION_FILTER[] = "com.microsoft:session-filter";
static const char SB_LINK_TIMEOUT[] = "com.microsoft:timeout";

typedef enum { SB_SESSION_FAILED, SB_SESSION_HELD, SB_SESSION_NONE } sb_session_answer;

// Asks for the waiting messages of one session, or of any free one when `session_id` is NULL. The
// service answers within a quarter of `item_ms`. No two links may share a name, so `n` differs.
static pn_link_t *sb_session_link(pn_session_t *ssn, uint32_t n, const char *entity_path, const char *session_id, int64_t item_ms) {
    char name[32];
    snprintf(name, sizeof(name), "session-rx-%u", n);
    pn_link_t *rx = pn_receiver(ssn, name);
    pn_terminus_t *source = pn_link_source(rx);
    pn_terminus_set_address(source, entity_path);
    pn_data_t *filter = pn_terminus_filter(source);
    pn_data_put_map(filter);
    pn_data_enter(filter);
    pn_data_put_symbol(filter, pn_bytes(sizeof(SB_SESSION_FILTER) - 1, SB_SESSION_FILTER));
    if (session_id) pn_data_put_string(filter, pn_bytes(strlen(session_id), session_id));
    else pn_data_put_null(filter);
    pn_data_exit(filter);
    pn_data_t *props = pn_link_properties(rx);
    pn_data_put_map(props);
    pn_data_enter(props);
    pn_data_put_symbol(props, pn_bytes(sizeof(SB_LINK_TIMEOUT) - 1, SB_LINK_TIMEOUT));
    pn_data_put_uint(props, (uint32_t)(item_ms / 4));
    pn_data_exit(props);
    // With settle-mode "second" the broker confirms the removal of each message.
    pn_link_set_rcv_settle_mode(rx, PN_RCV_SECOND);
    pn_link_open(rx);
    return rx;
}

// The service names the session that it gave. A refused link opens without one, before it closes.
static bool sb_names_session(pn_link_t *rx) {
    pn_data_t *d = pn_terminus_filter(pn_link_remote_source(rx));
    pn_data_rewind(d);
    if (!pn_data_next(d) || pn_data_type(d) != PN_MAP) return false;
    pn_bytes_t key;
    bool named = false;
    pn_data_enter(d);
    while (pn_data_next(d)) {
        if (pn_data_type(d) != PN_SYMBOL && pn_data_type(d) != PN_STRING) break;
        key = pn_data_type(d) == PN_SYMBOL ? pn_data_get_symbol(d) : pn_data_get_string(d);
        if (!pn_data_next(d)) break;
        if (sb_bytes_eq(key, SB_SESSION_FILTER)) named = pn_data_type(d) != PN_NULL;
    }
    pn_data_exit(d);
    return named;
}

static sb_session_answer sb_await_session(sb_amqp_ctx *ctx, pn_link_t *rx, int64_t item_ms) {
    ctx->deadline_ms = now_ms() + item_ms;
    for (;;) {
        pn_event_t *ev;
        while ((ev = pn_connection_driver_next_event(&ctx->driver)) != NULL) {
            pn_event_type_t et = pn_event_type(ev);
            bool ours = pn_event_link(ev) == rx;
            if (ours && et == PN_LINK_REMOTE_CLOSE) {
                const char *name = pn_condition_get_name(pn_link_remote_condition(rx));
                if (name && strcmp(name, SB_LINK_TIMEOUT) == 0) {
                    pn_link_close(rx);
                    return SB_SESSION_NONE;
                }
            }
            if (sb_check_remote_error(ctx, ev)) return SB_SESSION_FAILED;
            if (ours && et == PN_LINK_REMOTE_OPEN && sb_names_session(rx)) return SB_SESSION_HELD;
        }
        if (sb_ctx_pump(ctx) != 0) return SB_SESSION_FAILED;
    }
}

static bool sb_says_needs_session(const char *err) { return strstr(err, "requires sessions") != NULL; }

// Whether `rx` was refused because messages of this entity are only given out by session. The
// connection can go on then.
static bool sb_wants_session(sb_amqp_ctx *ctx, pn_link_t *rx) {
    if (!ctx->failed || !sb_says_needs_session(ctx->err)) return false;
    ctx->failed = false;
    ctx->err[0] = '\0';
    pn_link_close(rx);
    return true;
}

// A broker that ignores the request to stop sending has nothing left to send either.
static void sb_accept_late_drain(sb_amqp_ctx *ctx, bool draining_idle) {
    if (!ctx->failed || !draining_idle || now_ms() < ctx->deadline_ms) return;
    ctx->failed = false;
    ctx->err[0] = '\0';
}

// ── Dead-letter replay ────────────────────────────────────────────────────────

// The number or time that Service Bus noted on a message under `name`, or 0.
static int64_t sb_annotation(pn_message_t *msg, const char *name) {
    int64_t value = 0;
    pn_data_t *ann = pn_message_annotations(msg);
    pn_data_rewind(ann);
    if (pn_data_next(ann) && pn_data_type(ann) == PN_MAP) {
        pn_bytes_t key;
        pn_data_enter(ann);
        while (sb_next_map_entry(ann, &key)) {
            if (!sb_bytes_eq(key, name)) continue;
            value = pn_data_type(ann) == PN_TIMESTAMP ? pn_data_get_timestamp(ann) : sb_get_integer(ann);
        }
        pn_data_exit(ann);
    }
    return value;
}

static uint64_t sb_message_sequence(pn_message_t *msg) { return (uint64_t)sb_annotation(msg, "x-opt-sequence-number"); }

static bool sb_keep_annotation(pn_bytes_t key) {
    return sb_bytes_eq(key, "x-opt-partition-key");
}

static bool sb_keep_property(pn_bytes_t key) {
    return !sb_bytes_eq(key, "DeadLetterReason") && !sb_bytes_eq(key, "DeadLetterErrorDescription");
}

// Rewrites a flat map in place, keeping only the entries whose key passes `keep`.
static int sb_map_retain(pn_data_t *d, bool (*keep)(pn_bytes_t key)) {
    pn_data_rewind(d);
    if (!pn_data_next(d) || pn_data_type(d) != PN_MAP) return 0;
    pn_data_t *kept = pn_data(0);
    if (!kept) return -1;
    int rc = pn_data_put_map(kept);
    pn_data_enter(kept);
    pn_data_enter(d);
    size_t count = 0;
    while (rc == 0 && pn_data_next(d)) {
        pn_atom_t key = pn_data_get_atom(d);
        if (!pn_data_next(d)) break;
        if ((key.type != PN_STRING && key.type != PN_SYMBOL) || !keep(key.u.as_bytes)) continue;
        rc = pn_data_put_atom(kept, key);
        if (rc == 0) rc = pn_data_put_atom(kept, pn_data_get_atom(d));
        count++;
    }
    pn_data_exit(kept);
    if (rc == 0) {
        if (count > 0) rc = pn_data_copy(d, kept);
        else pn_data_clear(d);
    }
    pn_data_free(kept);
    return rc;
}

// Steps to the next entry of `props`, whose layout sb_amqp.h describes.
static bool sb_next_prop(const char **at, const char *end, char *type, const char **name, const char **value) {
    const char *p = *at;
    if (p >= end) return false;
    *type = *p++;
    *name = p;
    const char *stop = memchr(p, '\0', (size_t)(end - p));
    if (!stop) return false;
    *value = p = stop + 1;
    stop = memchr(p, '\0', (size_t)(end - p));
    if (!stop) return false;
    *at = stop + 1;
    return true;
}

static bool sb_props_have(const char *props, size_t len, pn_bytes_t key) {
    const char *at = props, *name, *value;
    char type;
    while (sb_next_prop(&at, props + len, &type, &name, &value)) {
        if (type != 'S' && sb_bytes_eq(key, name)) return true;
    }
    return false;
}

static bool sb_props_clear_subject(const char *props, size_t len) {
    const char *at = props, *name, *value;
    char type;
    while (props && sb_next_prop(&at, props + len, &type, &name, &value)) {
        if (type == 'S') return true;
    }
    return false;
}

// Sets or removes `props` on a message and keeps its properties with other names.
static int sb_put_props(pn_message_t *msg, const char *props, size_t len) {
    if (!props || len == 0) return 0;
    pn_data_t *old = pn_message_properties(msg);
    pn_data_t *all = pn_data(0);
    if (!all) return -1;
    int rc = pn_data_put_map(all);
    pn_data_enter(all);
    pn_data_rewind(old);
    if (pn_data_next(old) && pn_data_type(old) == PN_MAP) {
        pn_data_enter(old);
        while (rc == 0 && pn_data_next(old)) {
            pn_atom_t key = pn_data_get_atom(old);
            if (!pn_data_next(old)) break;
            if ((key.type == PN_STRING || key.type == PN_SYMBOL) && sb_props_have(props, len, key.u.as_bytes)) continue;
            rc = pn_data_put_atom(all, key);
            if (rc == 0) rc = pn_data_put_atom(all, pn_data_get_atom(old));
        }
    }
    const char *at = props, *name, *value;
    char type;
    while (rc == 0 && sb_next_prop(&at, props + len, &type, &name, &value)) {
        if (type == 'X' || type == 'S') continue;
        rc = pn_data_put_string(all, pn_bytes(strlen(name), name));
        if (rc != 0) break;
        switch (type) {
            case 'I': rc = pn_data_put_long(all, strtoll(value, NULL, 10)); break;
            case 'F': rc = pn_data_put_double(all, strtod(value, NULL)); break;
            case 'B': rc = pn_data_put_bool(all, strcmp(value, "true") == 0); break;
            default: rc = pn_data_put_string(all, pn_bytes(strlen(value), value)); break;
        }
    }
    pn_data_exit(all);
    if (rc == 0) {
        // A decoded message has room for its original properties only.
        pn_data_clear(old);
        pn_data_set_decode_limits(old, 0, 0);
        rc = pn_data_copy(old, all);
    }
    pn_data_free(all);
    return rc;
}

typedef struct {
    const char *message_id;
    const char *correlation_id;
    const char *session_id;
    const char *content_type;
    const char *subject;
    const char *props;
    size_t props_len;
    const char *body;
    size_t body_len;
    bool keep_body;
} sb_override;

// Turns a received or peeked message into one that can be sent again. Everything the
// original sender set is kept; broker-assigned fields are cleared. The absolute expiry is one
// of those: carried over, it could expire the copy on arrival.
static int sb_prepare_copy(pn_message_t *msg, const sb_override *ovr, bool keep_reason) {
    pn_data_clear(pn_message_instructions(msg));
    pn_message_set_delivery_count(msg, 0);
    pn_message_set_first_acquirer(msg, false);
    pn_message_set_creation_time(msg, 0);
    pn_message_set_expiry_time(msg, 0);
    if (sb_map_retain(pn_message_annotations(msg), sb_keep_annotation) != 0) return -1;
    if (!keep_reason && sb_map_retain(pn_message_properties(msg), sb_keep_property) != 0) return -1;
    if (!ovr) return 0;
    if (sb_put_props(msg, ovr->props, ovr->props_len) != 0) return -1;

    if (ovr->message_id && ovr->message_id[0]) {
        pn_atom_t id = { .type = PN_STRING, .u.as_bytes = pn_bytes(strlen(ovr->message_id), ovr->message_id) };
        pn_message_set_id(msg, id);
    }
    if (ovr->correlation_id && ovr->correlation_id[0]) {
        pn_atom_t cid = { .type = PN_STRING, .u.as_bytes = pn_bytes(strlen(ovr->correlation_id), ovr->correlation_id) };
        pn_message_set_correlation_id(msg, cid);
    }
    if (ovr->session_id && ovr->session_id[0]) {
        // Service Bus requires the partition key to equal the session ID when both are set.
        pn_data_clear(pn_message_annotations(msg));
        pn_message_set_group_id(msg, ovr->session_id);
    }
    if (ovr->content_type && ovr->content_type[0]) pn_message_set_content_type(msg, ovr->content_type);
    if (sb_props_clear_subject(ovr->props, ovr->props_len)) pn_message_set_subject(msg, NULL);
    if (ovr->subject && ovr->subject[0]) pn_message_set_subject(msg, ovr->subject);
    if (ovr->keep_body) return 0;
    pn_data_t *body = pn_message_body(msg);
    pn_data_rewind(body);
    // Java programs send text as an AMQP value, and may read nothing else.
    bool is_value = pn_data_next(body) && pn_data_type(body) == PN_STRING;
    pn_message_set_inferred(msg, !is_value);
    pn_data_clear(body);
    // A decoded message has room for its original body only.
    pn_data_set_decode_limits(body, 0, 0);
    pn_bytes_t bytes = pn_bytes(ovr->body_len, ovr->body ? ovr->body : "");
    return is_value ? pn_data_put_string(body, bytes) : pn_data_put_binary(body, bytes);
}

// Every scanned message stays locked until the replay ends, so the scan must not cover a whole
// large queue. Service Bus hands out no more once 4,500 messages of a queue are locked. Fewer
// waiting messages are scanned: a lock keeps them from the apps that should receive them, and one
// that expires counts as a failed delivery.
enum { SB_REPLAY_MAX_WINDOW = 50, SB_REPLAY_MAX_DEAD_SCAN = 4000, SB_REPLAY_MAX_WAITING_SCAN = 500 };

// Copies that may wait for an answer at the same time. When the connection breaks, it is unclear
// what became of so many messages at most.
enum { SB_REPLAY_OPEN = 10 };

typedef enum {
    SB_ITEM_WAITING = 0,
    SB_ITEM_SENT,    // the broker has not answered the copy yet
    SB_ITEM_COPIED,  // the copy arrived, or none is needed, and the removal is not confirmed yet
} sb_item_phase;

typedef struct {
    uint64_t seq;
    const sb_override *change;  // NULL to copy the message as it is
    uint8_t result;             // SB_REPLAY_*
    pn_delivery_t *original;    // NULL until the message is found
    pn_message_t *copy;
    sb_item_phase phase;        // How far it got; `result` says whether it is decided.
    pn_delivery_t *sent;
} sb_replay_item;

typedef struct {
    pn_link_t *rx;
    pn_link_t *tx;  // NULL to delete the messages without sending a copy.
    const char *kind;  // Of the messages, for the user.
    uint32_t max_scan;
    sb_replay_item *items;
    size_t count;
    sb_replay_item **found;  // In order of arrival, which is the order they are replayed in.
    size_t found_count;
    size_t next;  // Index in `found` of the item to start with next.
    size_t open;  // Items that were started and are not decided.
    uint32_t granted;  // Messages the broker may send in all.
    uint32_t scanned;
    sb_strbuf arriving;
    int64_t last_arrival_ms;
    int64_t item_ms;  // Time allowed for each item.
    char refusal[512];  // Why the first refused item was refused.
    char stop[512];  // Why no other item is started, while the open ones go on.
} sb_replay;

static void sb_replay_fail(sb_amqp_ctx *ctx, const char *msg) {
    snprintf(ctx->err, sizeof(ctx->err), "%s", msg);
    ctx->failed = true;
}

// The open item in `phase` that `dlv` is about.
static sb_replay_item *sb_replay_open_item(const sb_replay *r, sb_item_phase phase, const pn_delivery_t *dlv) {
    for (size_t i = 0; i < r->next; i++) {
        sb_replay_item *item = r->found[i];
        if (item->result != SB_REPLAY_NOT_TRIED || item->phase != phase) continue;
        if (dlv == (phase == SB_ITEM_SENT ? item->sent : item->original)) return item;
    }
    return NULL;
}

static void sb_replay_refuse(sb_replay *r, sb_replay_item *item, const char *why) {
    item->result = SB_REPLAY_REFUSED;
    if (!r->refusal[0]) snprintf(r->refusal, sizeof(r->refusal), "%s", why);
}

static void sb_replay_decided(sb_amqp_ctx *ctx, sb_replay *r) {
    r->open--;
    ctx->deadline_ms = now_ms() + r->item_ms;
}

// Starts no other item, and lets the open ones finish.
static void sb_replay_stop(sb_amqp_ctx *ctx, sb_replay *r, sb_replay_item *item, const char *why) {
    item->result = SB_REPLAY_UNCERTAIN;
    if (!r->stop[0]) snprintf(r->stop, sizeof(r->stop), "%s", why);
    sb_replay_decided(ctx, r);
}

// Lets the broker send up to `more` further messages.
static void sb_replay_grant(sb_replay *r, uint32_t more) {
    uint32_t window = r->granted - r->scanned;
    if (more > SB_REPLAY_MAX_WINDOW - window) more = SB_REPLAY_MAX_WINDOW - window;
    if (more > r->max_scan - r->granted) more = r->max_scan - r->granted;
    if (more == 0) return;
    pn_link_flow(r->rx, (int)more);
    r->granted += more;
}

// Non-matching messages stay locked while scanning: releasing one straight away makes the
// broker redeliver it, and the scan never gets past the head of the queue.
static void sb_replay_scan(sb_amqp_ctx *ctx, sb_replay *r, pn_delivery_t *dlv) {
    if (!pn_delivery_readable(dlv)) return;
    if (r->found_count == r->count) {
        sb_skip_arrivals(r->rx);
        return;
    }
    r->last_arrival_ms = now_ms();
    ctx->deadline_ms = r->last_arrival_ms + r->item_ms;  // A long scan may outlast one item's time.
    if (!sb_take_bytes(&r->arriving, dlv)) return;
    pn_link_advance(r->rx);
    r->scanned++;

    pn_message_t *msg = pn_message();
    sb_replay_item *item = NULL;
    if (sb_decode_arrived(&r->arriving, msg)) {
        uint64_t seq = sb_message_sequence(msg);
        for (size_t i = 0; i < r->count && !item; i++) {
            if (r->items[i].seq == seq && !r->items[i].original) item = &r->items[i];
        }
    }
    // Every message fetched in vain has to be unlocked again, which is slow. So only ask for as many
    // as are missing, and for more with each one that is not wanted.
    if (!item) sb_replay_grant(r, 2);
    else if (r->count - r->found_count - 1 > r->granted - r->scanned) sb_replay_grant(r, 1);
    if (item) {
        item->original = dlv;
        item->copy = msg;
        r->found[r->found_count++] = item;
    } else {
        pn_message_free(msg);
    }
}

static void sb_rejection(pn_delivery_t *dlv, char *why, size_t cap) {
    snprintf(why, cap, "the broker rejected the message");
    pn_condition_t *cond = pn_disposition_condition(pn_delivery_remote(dlv));
    if (pn_delivery_remote_state(dlv) != PN_REJECTED || !pn_condition_is_set(cond)) return;
    const char *name = pn_condition_get_name(cond);
    const char *desc = pn_condition_get_description(cond);
    snprintf(why, cap, "the broker rejected the message: %s: %s", name ? name : "amqp-error", desc ? desc : "no description");
}

static void sb_replay_on_outcome(sb_amqp_ctx *ctx, sb_replay *r, sb_replay_item *item, pn_delivery_t *dlv) {
    uint64_t state = pn_delivery_remote_state(dlv);
    if (state == 0 && !pn_delivery_settled(dlv)) return;
    char why[400];
    sb_rejection(dlv, why, sizeof(why));
    pn_delivery_settle(dlv);
    item->sent = NULL;
    if (state == PN_ACCEPTED) {
        item->phase = SB_ITEM_COPIED;
        pn_delivery_update(item->original, PN_ACCEPTED);
        ctx->deadline_ms = now_ms() + r->item_ms;
    } else if (state == 0) {
        sb_replay_stop(ctx, r, item, "no outcome was given");
    } else {
        sb_replay_refuse(r, item, why);
        sb_replay_decided(ctx, r);
    }
}

static void sb_replay_on_event(sb_amqp_ctx *ctx, sb_replay *r, pn_event_t *ev) {
    pn_event_type_t et = pn_event_type(ev);
    if (et == PN_LINK_REMOTE_OPEN && pn_event_link(ev) == r->rx) {
        r->last_arrival_ms = now_ms();
        return;
    }
    if (et != PN_DELIVERY) return;

    pn_delivery_t *dlv = pn_event_delivery(ev);
    if (pn_event_link(ev) == r->rx) {
        sb_replay_item *item = sb_replay_open_item(r, SB_ITEM_COPIED, dlv);
        if (!item) {
            sb_replay_scan(ctx, r, dlv);
        } else if (pn_delivery_updated(dlv)) {
            uint64_t state = pn_delivery_remote_state(dlv);
            if (state == PN_ACCEPTED || (state == 0 && pn_delivery_settled(dlv))) {
                pn_delivery_settle(dlv);
                item->result = SB_REPLAY_DONE;
                sb_replay_decided(ctx, r);
            } else {
                sb_replay_stop(ctx, r, item, "broker refused to complete the original");
            }
        }
    } else if (r->tx && pn_event_link(ev) == r->tx && pn_delivery_updated(dlv)) {
        sb_replay_item *item = sb_replay_open_item(r, SB_ITEM_SENT, dlv);
        if (item) sb_replay_on_outcome(ctx, r, item, dlv);
    }
}

// Starts with as many of the messages that were found as may be open.
static void sb_replay_start(sb_amqp_ctx *ctx, sb_replay *r) {
    size_t most = r->tx ? SB_REPLAY_OPEN : 1;
    while (r->open < most && r->next < r->found_count) {
        if (r->tx && pn_link_credit(r->tx) <= 0) return;
        sb_replay_item *item = r->found[r->next++];
        r->open++;
        if (!r->tx) {
            item->phase = SB_ITEM_COPIED;
            pn_delivery_update(item->original, PN_ACCEPTED);
            return;
        }
        char tag[24];
        snprintf(tag, sizeof(tag), "rpl%zu", r->next);
        if (sb_prepare_copy(item->copy, item->change, false) != 0 || sb_send_message_on_link(r->tx, item->copy, tag) != 0) {
            sb_replay_refuse(r, item, "failed to prepare the copy");
            sb_replay_decided(ctx, r);
            continue;
        }
        item->sent = sb_last_sent(r->tx);
        item->phase = SB_ITEM_SENT;
    }
}

// Sends the next copies when it can, or decides about messages that were not found. Returns false
// once nothing is left to do.
static bool sb_replay_step(sb_amqp_ctx *ctx, sb_replay *r, int64_t quiet_ms) {
    if (!r->stop[0]) sb_replay_start(ctx, r);
    if (r->open > 0) return true;
    if (r->stop[0]) return false;
    if (r->next < r->found_count) return true;
    if (r->found_count == r->count) return false;

    bool out_of_reach = r->scanned >= r->max_scan;
    bool arriving = pn_link_current(r->rx) != NULL;
    if (!out_of_reach && (arriving || r->last_arrival_ms == 0 || now_ms() - r->last_arrival_ms <= quiet_ms)) return true;
    for (size_t i = 0; i < r->count; i++) {
        if (r->items[i].original) continue;
        unsigned long long seq = r->items[i].seq;
        char why[256];
        if (out_of_reach) {
            snprintf(why, sizeof(why), "message #%llu is not among the first %u available %s messages", seq, r->max_scan, r->kind);
            sb_replay_fail(ctx, why);
            return false;
        }
        snprintf(why, sizeof(why), "message #%llu not found among %u available %s messages; it may be locked by another receiver",
                 seq, r->scanned, r->kind);
        sb_replay_refuse(r, &r->items[i], why);
    }
    return false;
}

enum { SB_DRAIN_WAIT_MS = 2000, SB_RELEASE_WAIT_MS = 5000 };

// An accepted original has a copy, so it must not become available again.
static bool sb_must_release(pn_delivery_t *d) {
    return !pn_delivery_partial(d) && pn_delivery_local_state(d) != PN_ACCEPTED;
}

// Settles the releases that the broker has confirmed and returns how many it has not.
static uint32_t sb_settle_released(pn_link_t *rx) {
    uint32_t waiting = 0;
    pn_delivery_t *next = NULL;
    for (pn_delivery_t *d = pn_unsettled_head(rx); d != NULL; d = next) {
        next = pn_unsettled_next(d);
        if (!sb_must_release(d)) continue;
        if (pn_delivery_settled(d) || pn_delivery_remote_state(d) != 0) pn_delivery_settle(d);
        else waiting++;
    }
    return waiting;
}

// Handles one round of input. Returns false once the connection or the time limit is gone.
static bool sb_wind_down(sb_amqp_ctx *ctx) {
    if (sb_ctx_pump(ctx) != 0) return false;
    pn_event_t *ev;
    while ((ev = pn_connection_driver_next_event(&ctx->driver)) != NULL) {
        if (sb_check_remote_error(ctx, ev)) return false;
    }
    return true;
}

// Whether the broker may still send. A message counts as credit until the link has moved past it,
// including those that came in while the copy was being sent.
static bool sb_may_receive(pn_link_t *rx) {
    sb_skip_arrivals(rx);
    return pn_link_credit(rx) > 0;
}

// Unlocks every message that was received and not accepted, for as long as the broker goes on
// confirming. The order matters: while the broker may still send, it hands released messages
// straight back, and it drops releases it has not handled when the connection ends. Either would
// leave messages locked until their locks expire.
static void sb_release_locks(sb_amqp_ctx *ctx, pn_link_t *rx) {
    char cause[sizeof(ctx->err)];
    memcpy(cause, ctx->err, sizeof(cause));
    ctx->failed = false;

    pn_link_drain(rx, 0);
    ctx->deadline_ms = now_ms() + SB_DRAIN_WAIT_MS;
    while (sb_may_receive(rx) && sb_wind_down(ctx)) {}

    for (pn_delivery_t *d = pn_unsettled_head(rx); d != NULL; d = pn_unsettled_next(d)) {
        if (sb_must_release(d)) pn_delivery_update(d, PN_RELEASED);
    }
    ctx->failed = false;
    ctx->deadline_ms = now_ms() + SB_RELEASE_WAIT_MS;
    uint32_t waiting = sb_settle_released(rx);
    while (waiting > 0 && sb_wind_down(ctx)) {
        uint32_t left = sb_settle_released(rx);
        if (left < waiting) ctx->deadline_ms = now_ms() + SB_RELEASE_WAIT_MS;
        waiting = left;
    }
    memcpy(ctx->err, cause, sizeof(cause));
}

// ── Peek and send building blocks ─────────────────────────────────────────────

// Returns true to take ownership of `msg`.
typedef bool (*sb_message_fn)(void *user, pn_message_t *msg);

static int sb_send_peek_request(pn_link_t *tx, const char *reply_addr, uint32_t page, uint64_t from_seq, uint32_t max_count) {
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
    pn_data_put_long(body, (int64_t)from_seq);
    pn_data_put_string(body, pn_bytes(13, "message-count"));
    pn_data_put_int(body, (int32_t)max_count);
    pn_data_exit(body);

    char tag[16];
    snprintf(tag, sizeof(tag), "pk%u", page);
    int rc = sb_send_message_on_link(tx, req, tag);
    pn_message_free(req);
    return rc;
}

typedef struct {
    uint32_t count;
    uint64_t last_seq;
} sb_peek_page;

static void sb_each_peeked_message(pn_data_t *d, sb_message_fn on_message, void *user, sb_peek_page *page) {
    pn_bytes_t key;
    pn_data_rewind(d);
    if (!pn_data_next(d) || pn_data_type(d) != PN_MAP) return;
    pn_data_enter(d);
    while (sb_next_map_entry(d, &key)) {
        if (!sb_bytes_eq(key, "messages") || pn_data_type(d) != PN_LIST) continue;
        pn_data_enter(d);
        while (pn_data_next(d)) {
            if (pn_data_type(d) != PN_MAP) continue;
            pn_data_enter(d);
            while (sb_next_map_entry(d, &key)) {
                if (!sb_bytes_eq(key, "message") || pn_data_type(d) != PN_BINARY) continue;
                pn_bytes_t raw = pn_data_get_binary(d);
                pn_message_t *msg = pn_message();
                bool decoded = pn_message_decode(msg, raw.start, raw.size) == 0;
                if (decoded) {
                    page->count++;
                    page->last_seq = sb_message_sequence(msg);
                }
                bool taken = decoded && on_message(user, msg);
                if (!taken) pn_message_free(msg);
            }
            pn_data_exit(d);
        }
        pn_data_exit(d);
    }
    pn_data_exit(d);
}

// Service Bus limits messages per second and answers 503 above that. The waits double from a tenth
// of the operation's timeout, so 1 + 2 + 4 + 8 seconds by default.
enum { SB_STATUS_BUSY = 503, SB_BUSY_RETRIES = 4 };

// `answer` holds the bytes of an answer that has not arrived completely.
static int sb_peek_pages(
    sb_amqp_ctx *ctx, pn_session_t *ssn, const char *entity_path, bool is_dlq,
    uint64_t from_seq, uint32_t max_count, uint32_t retries, sb_message_fn on_message, void *user, sb_strbuf *answer
) {
    char mgmt_addr[512];
    snprintf(mgmt_addr, sizeof(mgmt_addr), "%s%s/$management", entity_path, is_dlq ? "/$DeadLetterQueue" : "");
    char reply_addr[128];
    sb_reply_address(reply_addr, sizeof(reply_addr), "mgmt");

    // One connection may peek more than once, and no two of its links may share a name.
    char tx_name[140], rx_name[140];
    snprintf(tx_name, sizeof(tx_name), "%s-tx", reply_addr);
    snprintf(rx_name, sizeof(rx_name), "%s-rx", reply_addr);
    pn_link_t *tx = pn_sender(ssn, tx_name);
    pn_terminus_set_address(pn_link_target(tx), mgmt_addr);
    pn_terminus_set_address(pn_link_source(tx), reply_addr);
    pn_link_open(tx);

    pn_link_t *rx = pn_receiver(ssn, rx_name);
    pn_terminus_set_address(pn_link_source(rx), mgmt_addr);
    pn_terminus_set_address(pn_link_target(rx), reply_addr);
    pn_link_flow(rx, 1);
    pn_link_open(rx);

    const int64_t page_ms = ctx->answer_ms;
    ctx->deadline_ms = now_ms() + page_ms;
    uint32_t pages = 0, refusals = 0;
    int64_t ask_at_ms = 0;
    bool request_due = true;
    for (;;) {
        pn_event_t *ev;
        while ((ev = pn_connection_driver_next_event(&ctx->driver)) != NULL) {
            if (sb_check_remote_error(ctx, ev)) return -1;
            pn_event_type_t et = pn_event_type(ev);
            if (et != PN_DELIVERY || pn_event_link(ev) != rx) continue;
            pn_delivery_t *dlv = pn_event_delivery(ev);
            if (!pn_delivery_readable(dlv)) continue;

            bool complete = sb_take_bytes(answer, dlv);
            ctx->deadline_ms = now_ms() + page_ms;
            if (!complete) continue;

            pn_delivery_update(dlv, PN_ACCEPTED);
            pn_delivery_settle(dlv);
            pn_message_t *resp = pn_message();
            int rc = -1;
            sb_peek_page page = {0, 0};
            if (!sb_decode_arrived(answer, resp)) {
                snprintf(ctx->err, sizeof(ctx->err), "failed to decode peek response");
            } else {
                int64_t status = sb_response_status(resp);
                if (status >= 200 && status < 300) {
                    if (status != 204) sb_each_peeked_message(pn_message_body(resp), on_message, user, &page);
                    rc = 0;
                    refusals = 0;
                } else if (status == SB_STATUS_BUSY) {
                    ctx->busy = refusals == retries;
                    if (!ctx->busy) {
                        ask_at_ms = now_ms() + ((page_ms / 10) << refusals++);
                        ctx->deadline_ms = ask_at_ms + page_ms;
                        request_due = true;
                    }
                    snprintf(ctx->err, sizeof(ctx->err), "too many requests right now; try again in a moment");
                } else {
                    snprintf(ctx->err, sizeof(ctx->err), "peek management call returned status %lld", (long long)status);
                    sb_response_text(resp, "statusDescription", "status-description", ctx->err, sizeof(ctx->err));
                }
            }
            pn_message_free(resp);
            if (rc != 0 && request_due) {
                pn_link_flow(rx, 1);
                continue;
            }
            if (rc == 0 && page.count > 0 && page.count < max_count && page.last_seq >= from_seq) {
                max_count -= page.count;
                from_seq = page.last_seq + 1;
                ctx->deadline_ms = now_ms() + page_ms;
                pn_link_flow(rx, 1);
                request_due = true;
                continue;
            }
            pn_link_close(tx);
            pn_link_close(rx);
            return rc;
        }
        if (request_due && now_ms() >= ask_at_ms && pn_link_credit(tx) > 0) {
            if (sb_send_peek_request(tx, reply_addr, ++pages, from_seq, max_count) != 0) {
                snprintf(ctx->err, sizeof(ctx->err), "failed to encode peek request");
                return -1;
            }
            request_due = false;
        }
        if (sb_ctx_pump(ctx) != 0) return -1;
    }
}

// Peeks up to `max_count` messages from `from_seq` on, calling `on_message` for each. On failure
// ctx->err says why. The service may answer with fewer messages than asked for, so only an empty
// answer marks the end of the queue. A busy service is asked again, which is safe as peeking changes
// nothing, up to `retries` times; ctx->busy tells that it stayed busy.
static int sb_peek_messages(
    sb_amqp_ctx *ctx, pn_session_t *ssn, const char *entity_path, bool is_dlq,
    uint64_t from_seq, uint32_t max_count, uint32_t retries, sb_message_fn on_message, void *user
) {
    sb_strbuf answer = {0};
    int rc = sb_peek_pages(ctx, ssn, entity_path, is_dlq, from_seq, max_count, retries, on_message, user, &answer);
    sb_sb_free(&answer);
    return rc;
}

// *unanswered tells that the message was sent and no verdict came.
static int sb_send_and_wait(sb_amqp_ctx *ctx, pn_session_t *ssn, const char *target_path, pn_message_t *msg, bool *unanswered) {
    pn_link_t *tx = pn_sender(ssn, "sb-tx");
    pn_terminus_set_address(pn_link_target(tx), target_path);
    pn_link_open(tx);

    bool sent = false;
    for (;;) {
        pn_event_t *ev;
        while ((ev = pn_connection_driver_next_event(&ctx->driver)) != NULL) {
            if (sb_check_remote_error(ctx, ev)) return -1;
            pn_event_type_t et = pn_event_type(ev);
            if (!sent && et == PN_LINK_FLOW && pn_event_link(ev) == tx && pn_link_credit(tx) > 0) {
                if (sb_send_message_on_link(tx, msg, "snd1") != 0) {
                    snprintf(ctx->err, sizeof(ctx->err), "failed to encode AMQP send message");
                    return -1;
                }
                sent = *unanswered = true;
            } else if (sent && et == PN_DELIVERY && pn_event_link(ev) == tx) {
                pn_delivery_t *dlv = pn_event_delivery(ev);
                if (!pn_delivery_updated(dlv)) continue;
                *unanswered = false;
                uint64_t state = pn_delivery_remote_state(dlv);
                sb_rejection(dlv, ctx->err, sizeof(ctx->err));
                pn_delivery_settle(dlv);
                if (state != PN_ACCEPTED) return -1;
                ctx->err[0] = '\0';
                return 0;
            }
        }
        if (sb_ctx_pump(ctx) != 0) return -1;
    }
}

// Sends `msg` to `target_path` and waits for the broker's verdict. On failure ctx->err says why, and
// whether the message may have arrived all the same.
static int sb_send_and_confirm(sb_amqp_ctx *ctx, pn_session_t *ssn, const char *target_path, pn_message_t *msg) {
    bool unanswered = false;
    int rc = sb_send_and_wait(ctx, ssn, target_path, msg, &unanswered);
    if (rc != 0 && unanswered) {
        char cause[400];
        snprintf(cause, sizeof(cause), "%s", ctx->err);
        snprintf(ctx->err, sizeof(ctx->err), "%s; the message may have arrived", cause);
    }
    return rc;
}

static pn_message_t *sb_new_message(
    const char *message_id, const char *correlation_id, const char *session_id,
    const char *content_type, const char *subject, const char *props, size_t props_len, const char *body, size_t body_len
) {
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
    if (subject && subject[0]) pn_message_set_subject(m, subject);
    pn_message_set_inferred(m, true);
    if (sb_put_props(m, props, props_len) != 0 || pn_data_put_binary(pn_message_body(m), pn_bytes(body_len, body ? body : "")) != 0) {
        pn_message_free(m);
        return NULL;
    }
    return m;
}

typedef struct {
    sb_strbuf out;
    bool any;
} sb_peek_json;

static bool sb_collect_json(void *user, pn_message_t *msg) {
    sb_peek_json *json = user;
    if (json->any) sb_sb_append_char(&json->out, ',');
    json->any = true;
    sb_append_message_json(&json->out, msg);
    return false;
}

typedef struct {
    uint64_t seq;
    pn_message_t *found;
} sb_peek_one;

// Peeking starts at the first message at or after the requested number, so a missing message
// shows up as a later one.
static bool sb_keep_exact(void *user, pn_message_t *msg) {
    sb_peek_one *one = user;
    if (one->found || sb_message_sequence(msg) != one->seq) return false;
    one->found = msg;
    return true;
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
    const char *sas_token,
    const char *entity_path, int32_t is_dlq, uint64_t from_seq, uint32_t max_count,
    uint32_t timeout_ms, uint8_t *out_buf, size_t out_cap, uint32_t *out_len, uint64_t *kept
) {
    if (!host || !entity_path || !out_buf || !out_len || !kept) {
        return write_err(out_buf, out_cap, out_len, "invalid arguments to sb_amqp_peek");
    }
    *kept = 0;

    sb_amqp_ctx ctx;
    char err[512] = "";
    if (sb_ctx_open(&ctx, host, port, use_tls, timeout_ms, err, sizeof(err)) != 0) {
        return write_err(out_buf, out_cap, out_len, err);
    }

    pn_session_t *ssn = pn_session(ctx.driver.connection);
    pn_session_open(ssn);

    if (sb_cbs_auth(&ctx, ssn, host, &(sb_grant){ entity_path, sas_token }, 1) != 0) {
        int32_t rc = write_err(out_buf, out_cap, out_len, ctx.err);
        sb_ctx_close(&ctx);
        return rc;
    }

    sb_peek_json json = {.any = false};
    sb_sb_init(&json.out, 4096);
    sb_sb_append_char(&json.out, '[');
    int peeked = sb_peek_messages(&ctx, ssn, entity_path, is_dlq != 0, from_seq == 0 ? 1 : from_seq,
                                  max_count == 0 ? 50 : max_count, SB_BUSY_RETRIES, sb_collect_json, &json);
    sb_sb_append_char(&json.out, ']');
    sb_ctx_close(&ctx);

    int32_t rc;
    if (peeked != 0) {
        rc = write_err(out_buf, out_cap, out_len, ctx.err[0] ? ctx.err : "AMQP peek failed");
        if (ctx.busy) rc = SB_AMQP_BUSY;
    } else if (json.out.oom || json.out.len >= UINT32_MAX) {
        rc = write_err(out_buf, out_cap, out_len, "peeked messages do not fit in memory");
    } else if (json.out.len >= out_cap) {
        *out_len = (uint32_t)json.out.len;
        *kept = (uint64_t)(uintptr_t)json.out.data;
        return SB_AMQP_BUFFER_TOO_SMALL;
    } else {
        rc = write_buf_len(out_buf, out_cap, out_len, json.out.data, json.out.len);
    }
    sb_sb_free(&json.out);
    return rc;
}

void sb_amqp_take_kept(uint64_t kept, uint8_t *out_buf, size_t out_cap) {
    char *data = (char *)(uintptr_t)kept;
    if (data && out_buf && out_cap > 0) memcpy(out_buf, data, out_cap);
    free(data);
}

int32_t sb_amqp_send(
    const char *host, uint16_t port, int32_t use_tls,
    const char *sas_token,
    const char *entity_path, const char *message_id, const char *correlation_id,
    const char *session_id, const char *content_type, const char *subject, const char *props, size_t props_len, const char *body,
    size_t body_len, uint32_t timeout_ms,
    uint8_t *err_buf, size_t err_cap, uint32_t *err_len
) {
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

    if (sb_cbs_auth(&ctx, ssn, host, &(sb_grant){ entity_path, sas_token }, 1) != 0) {
        int32_t rc = write_err(err_buf, err_cap, err_len, ctx.err);
        sb_ctx_close(&ctx);
        return rc;
    }

    pn_message_t *m = sb_new_message(message_id, correlation_id, session_id, content_type, subject, props, props_len, body, body_len);
    if (!m) snprintf(ctx.err, sizeof(ctx.err), "failed to encode the message");
    int sent = m ? sb_send_and_confirm(&ctx, ssn, entity_path, m) : -1;
    pn_message_free(m);
    sb_ctx_close(&ctx);
    if (sent != 0) return write_err(err_buf, err_cap, err_len, ctx.err[0] ? ctx.err : "AMQP send failed");
    *err_len = 0;
    err_buf[0] = '\0';
    return 0;
}

// ── Scheduled messages ────────────────────────────────────────────────────────

// Sends one request to `$management` of `entity_path` and returns the answer when it is a success,
// or NULL with ctx->err. *refused tells that the service said no, and *sent that it was asked. The
// request is not repeated, as it changes something.
static pn_message_t *sb_manage(
    sb_amqp_ctx *ctx, pn_session_t *ssn, const char *entity_path, const char *operation,
    pn_message_t *req, bool *sent, bool *refused
) {
    char address[512], reply_addr[128], tx_name[140], rx_name[140];
    snprintf(address, sizeof(address), "%s/$management", entity_path);
    sb_reply_address(reply_addr, sizeof(reply_addr), "mgmt");
    snprintf(tx_name, sizeof(tx_name), "%s-tx", reply_addr);
    snprintf(rx_name, sizeof(rx_name), "%s-rx", reply_addr);

    pn_message_set_reply_to(req, reply_addr);
    pn_data_t *props = pn_message_properties(req);
    pn_data_put_map(props);
    pn_data_enter(props);
    pn_data_put_string(props, pn_bytes(9, "operation"));
    pn_data_put_string(props, pn_bytes(strlen(operation), operation));
    pn_data_exit(props);

    pn_link_t *tx = pn_sender(ssn, tx_name);
    pn_terminus_set_address(pn_link_target(tx), address);
    pn_terminus_set_address(pn_link_source(tx), reply_addr);
    pn_link_open(tx);
    pn_link_t *rx = pn_receiver(ssn, rx_name);
    pn_terminus_set_address(pn_link_source(rx), address);
    pn_terminus_set_address(pn_link_target(rx), reply_addr);
    pn_link_flow(rx, 1);
    pn_link_open(rx);

    for (;;) {
        pn_event_t *ev;
        while ((ev = pn_connection_driver_next_event(&ctx->driver)) != NULL) {
            if (sb_check_remote_error(ctx, ev)) return NULL;
            if (pn_event_type(ev) != PN_DELIVERY) continue;
            pn_delivery_t *dlv = pn_event_delivery(ev);
            if (pn_event_link(ev) != rx || pn_delivery_partial(dlv) || !pn_delivery_readable(dlv)) continue;

            size_t len = 0;
            pn_bytes_t raw = sb_recv_delivery_bytes(dlv, &len);
            pn_delivery_update(dlv, PN_ACCEPTED);
            pn_delivery_settle(dlv);
            pn_message_t *resp = pn_message();
            bool decoded = raw.start && pn_message_decode(resp, raw.start, len) == 0;
            free((void *)raw.start);
            int64_t status = decoded ? sb_response_status(resp) : 0;
            ctx->status = status;
            ctx->condition[0] = '\0';
            if (decoded) sb_response_text(resp, "errorCondition", "error-condition", ctx->condition, sizeof(ctx->condition));
            pn_link_close(tx);
            pn_link_close(rx);
            if (status >= 200 && status < 300) return resp;
            *refused = status != 0;
            if (!*refused) {
                snprintf(ctx->err, sizeof(ctx->err), "the answer could not be read");
            } else if (status == SB_STATUS_BUSY) {
                snprintf(ctx->err, sizeof(ctx->err), "too many requests right now; try again in a moment");
            } else {
                snprintf(ctx->err, sizeof(ctx->err), "status %lld", (long long)status);
                sb_response_text(resp, "statusDescription", "status-description", ctx->err, sizeof(ctx->err));
            }
            pn_message_free(resp);
            return NULL;
        }
        if (!*sent && pn_link_credit(tx) > 0) {
            if (sb_send_message_on_link(tx, req, "mg1") != 0) {
                snprintf(ctx->err, sizeof(ctx->err), "failed to encode the request");
                return NULL;
            }
            *sent = true;
        }
        if (sb_ctx_pump(ctx) != 0) return NULL;
    }
}

static void sb_put_entry(pn_data_t *d, const char *key, const char *value) {
    if (!value || !value[0]) return;
    pn_data_put_string(d, pn_bytes(strlen(key), key));
    pn_data_put_string(d, pn_bytes(strlen(value), value));
}

// Returns NULL when out of memory.
static pn_message_t *sb_schedule_request(pn_message_t *msg, const char *message_id, const char *session_id, uint64_t due_ms) {
    pn_data_t *ann = pn_message_annotations(msg);
    pn_data_put_map(ann);
    pn_data_enter(ann);
    pn_data_put_symbol(ann, pn_bytes(28, "x-opt-scheduled-enqueue-time"));
    pn_data_put_timestamp(ann, (pn_timestamp_t)due_ms);
    pn_data_exit(ann);

    size_t len = 0;
    char *raw = NULL;
    int rc = PN_OVERFLOW;
    for (size_t cap = 4096; rc == PN_OVERFLOW; cap *= 2) {
        char *grown = (char *)realloc(raw, cap);
        if (!grown) break;
        raw = grown;
        len = cap;
        rc = pn_message_encode(msg, raw, &len);
    }
    if (rc != 0) {
        free(raw);
        return NULL;
    }

    pn_message_t *req = pn_message();
    pn_data_t *body = pn_message_body(req);
    pn_data_put_map(body);
    pn_data_enter(body);
    pn_data_put_string(body, pn_bytes(8, "messages"));
    pn_data_put_list(body);
    pn_data_enter(body);
    pn_data_put_map(body);
    pn_data_enter(body);
    sb_put_entry(body, "message-id", message_id);
    sb_put_entry(body, "session-id", session_id);
    pn_data_put_string(body, pn_bytes(7, "message"));
    pn_data_put_binary(body, pn_bytes(len, raw));
    pn_data_exit(body);
    pn_data_exit(body);
    pn_data_exit(body);
    free(raw);
    return req;
}

static uint64_t sb_first_sequence(pn_message_t *resp) {
    pn_data_t *d = pn_message_body(resp);
    pn_bytes_t key;
    pn_data_rewind(d);
    if (!pn_data_next(d) || pn_data_type(d) != PN_MAP) return 0;
    pn_data_enter(d);
    while (sb_next_map_entry(d, &key)) {
        if (!sb_bytes_eq(key, "sequence-numbers")) continue;
        pn_data_enter(d);
        return pn_data_next(d) ? (uint64_t)sb_get_integer(d) : 0;
    }
    return 0;
}

int32_t sb_amqp_schedule(
    const char *host, uint16_t port, int32_t use_tls, const char *sas_token, const char *entity_path,
    const char *message_id, const char *correlation_id, const char *session_id, const char *content_type, const char *subject,
    const char *props, size_t props_len, const char *body, size_t body_len, uint64_t due_ms, uint32_t timeout_ms, uint64_t *seq,
    uint8_t *err_buf, size_t err_cap, uint32_t *err_len
) {
    if (!host || !entity_path || !seq || !err_buf || !err_len) {
        return write_err(err_buf, err_cap, err_len, "invalid arguments to sb_amqp_schedule");
    }
    *seq = 0;
    sb_amqp_ctx ctx;
    char err[1024] = "";
    if (sb_ctx_open(&ctx, host, port, use_tls, timeout_ms, err, sizeof(err)) != 0) {
        return write_err(err_buf, err_cap, err_len, err);
    }
    pn_session_t *ssn = pn_session(ctx.driver.connection);
    pn_session_open(ssn);

    bool sent = false, refused = false;
    if (sb_cbs_auth(&ctx, ssn, host, &(sb_grant){ entity_path, sas_token }, 1) == 0) {
        pn_message_t *msg = sb_new_message(message_id, correlation_id, session_id, content_type, subject, props, props_len, body, body_len);
        pn_message_t *req = msg ? sb_schedule_request(msg, message_id, session_id, due_ms) : NULL;
        pn_message_free(msg);
        pn_message_t *resp = req ? sb_manage(&ctx, ssn, entity_path, "com.microsoft:schedule-message", req, &sent, &refused) : NULL;
        if (resp) *seq = sb_first_sequence(resp);
        if (resp && *seq == 0) snprintf(ctx.err, sizeof(ctx.err), "the answer has no sequence number");
        pn_message_free(resp);
        pn_message_free(req);
    }
    if (*seq == 0) {
        const char *cause = ctx.err[0] ? ctx.err : "failed to encode the message";
        if (sent && !refused) snprintf(err, sizeof(err), "%s; the message may have been scheduled", cause);
        else snprintf(err, sizeof(err), "%s", cause);
    }
    sb_ctx_close(&ctx);
    if (*seq == 0) {
        int32_t rc = write_err(err_buf, err_cap, err_len, err);
        return refused ? SB_AMQP_REFUSED : rc;
    }
    *err_len = 0;
    err_buf[0] = '\0';
    return 0;
}

static pn_message_t *sb_cancel_request(uint64_t seq) {
    pn_message_t *req = pn_message();
    pn_data_t *d = pn_message_body(req);
    pn_data_put_map(d);
    pn_data_enter(d);
    pn_data_put_string(d, pn_bytes(16, "sequence-numbers"));
    pn_data_put_array(d, false, PN_LONG);
    pn_data_enter(d);
    pn_data_put_long(d, (int64_t)seq);
    pn_data_exit(d);
    pn_data_exit(d);
    return req;
}

// Whether the last answer says that there is no such message. For a number that was asked
// for before, Service Bus says that it "is already being cancelled", also when it never existed.
static bool sb_is_not_there(const sb_amqp_ctx *ctx) {
    return ctx->status == 404 || strcmp(ctx->condition, "com.microsoft:message-not-found") == 0 ||
           (ctx->status == 400 && strcmp(ctx->condition, "amqp:not-allowed") == 0);
}

// Asks for one message at a time. When the service refuses a request because of one number, it leaves
// the other messages of that request scheduled but impossible to cancel.
int32_t sb_amqp_cancel_scheduled(
    const char *host, uint16_t port, int32_t use_tls, const char *sas_token, const char *entity_path,
    const uint64_t *seqs, size_t count, uint32_t timeout_ms, uint8_t *results, size_t results_cap,
    uint8_t *err_buf, size_t err_cap, uint32_t *err_len
) {
    if (!host || !entity_path || !seqs || !results || results_cap < count || !err_buf || !err_len) {
        return write_err(err_buf, err_cap, err_len, "invalid arguments to sb_amqp_cancel_scheduled");
    }
    memset(results, SB_CANCEL_NOT_TRIED, count);
    sb_amqp_ctx ctx;
    char detail[1024] = "";
    if (sb_ctx_open(&ctx, host, port, use_tls, timeout_ms, detail, sizeof(detail)) != 0) {
        return write_err(err_buf, err_cap, err_len, detail);
    }
    pn_session_t *ssn = pn_session(ctx.driver.connection);
    pn_session_open(ssn);

    bool stopped = sb_cbs_auth(&ctx, ssn, host, &(sb_grant){ entity_path, sas_token }, 1) != 0;
    for (size_t i = 0; i < count && !stopped; i++) {
        bool sent = false, refused = false;
        ctx.deadline_ms = now_ms() + (timeout_ms > 0 ? timeout_ms : 10000);
        pn_message_t *req = sb_cancel_request(seqs[i]);
        pn_message_t *resp = sb_manage(&ctx, ssn, entity_path, "com.microsoft:cancel-scheduled-message", req, &sent, &refused);
        pn_message_free(req);
        if (resp) {
            results[i] = SB_CANCEL_DONE;
        // Anything else, such as throttling or a missing permission, would be the same for the next one.
        } else if (refused && sb_is_not_there(&ctx)) {
            results[i] = SB_CANCEL_REFUSED;
            if (!detail[0]) snprintf(detail, sizeof(detail), "%s", ctx.err);
        } else {
            if (sent && !refused) results[i] = SB_CANCEL_UNCERTAIN;
            stopped = true;
        }
        pn_message_free(resp);
    }
    if (stopped) snprintf(detail, sizeof(detail), "%s", ctx.err);
    sb_ctx_close(&ctx);
    int32_t rc = write_err(err_buf, err_cap, err_len, detail);
    return stopped ? rc : 0;
}

int32_t sb_amqp_resend(
    const char *host, uint16_t port, int32_t use_tls, const char *sas_token,
    const char *entity_path, const char *target_path, const char *target_sas_token, uint64_t seq,
    const char *message_id, const char *correlation_id, const char *session_id, const char *content_type, const char *subject,
    const char *props, size_t props_len, const char *body, size_t body_len, int32_t keep_body, uint32_t timeout_ms,
    uint8_t *err_buf, size_t err_cap, uint32_t *err_len
) {
    if (!host || !entity_path || !target_path || !err_buf || !err_len) {
        return write_err(err_buf, err_cap, err_len, "invalid arguments to sb_amqp_resend");
    }

    sb_amqp_ctx ctx;
    char err[512] = "";
    if (sb_ctx_open(&ctx, host, port, use_tls, timeout_ms, err, sizeof(err)) != 0) {
        return write_err(err_buf, err_cap, err_len, err);
    }
    pn_session_t *ssn = pn_session(ctx.driver.connection);
    pn_session_open(ssn);

    sb_override change = {
        .message_id = message_id,
        .correlation_id = correlation_id,
        .session_id = session_id,
        .content_type = content_type,
        .subject = subject,
        .props = props,
        .props_len = props_len,
        .body = body,
        .body_len = body_len,
        .keep_body = keep_body != 0,
    };
    sb_peek_one one = {.seq = seq, .found = NULL};
    bool done = false;
    const sb_grant grants[] = { { entity_path, sas_token }, { target_path, target_sas_token } };
    if (sb_cbs_auth(&ctx, ssn, host, grants, 2) == 0 &&
        sb_peek_messages(&ctx, ssn, entity_path, false, seq, 1, SB_BUSY_RETRIES, sb_keep_exact, &one) == 0) {
        if (!one.found) {
            snprintf(ctx.err, sizeof(ctx.err), "message #%llu is no longer in the queue; nothing was sent", (unsigned long long)seq);
        } else if (sb_prepare_copy(one.found, &change, false) != 0) {
            snprintf(ctx.err, sizeof(ctx.err), "failed to prepare the copy");
        } else {
            done = sb_send_and_confirm(&ctx, ssn, target_path, one.found) == 0;
        }
    }
    if (one.found) pn_message_free(one.found);
    sb_ctx_close(&ctx);
    if (!done) return write_err(err_buf, err_cap, err_len, ctx.err[0] ? ctx.err : "resend failed");
    *err_len = 0;
    err_buf[0] = '\0';
    return 0;
}

// Replays `items` over one connection and sets the result of each, or deletes them when
// `target_path` is NULL. Returns 0 when all of them were tried. `detail` says why it stopped or else
// why the first refused item was refused.
// `session_id` is for the waiting messages of a queue with sessions, or else NULL.
// Says why a replay or a deletion ended. `unanswered` of the `uncertain` messages have a copy that
// was not confirmed.
static void sb_describe_stop(char *detail, size_t cap, const char *cause, size_t uncertain, size_t unanswered, bool copies) {
    if (uncertain == 0) {
        snprintf(detail, cap, "%s", cause);
    } else if (!copies) {
        snprintf(detail, cap, "the broker did not confirm the deletion (%s)", cause);
    } else if (uncertain == 1 && unanswered == 0) {
        snprintf(detail, cap,
                 "the copy was delivered, but the original may still be in the dead-letter queue (%s); replaying again would duplicate it",
                 cause);
    } else if (unanswered == 0) {
        snprintf(detail, cap,
                 "%zu copies were delivered, but their originals may still be in the dead-letter queue (%s); replaying again would duplicate them",
                 uncertain, cause);
    } else if (uncertain == 1) {
        snprintf(detail, cap, "the broker did not confirm the copy (%s); check the target before replaying again", cause);
    } else {
        snprintf(detail, cap, "the broker did not confirm %zu copies or the removal of their originals (%s); check the target before replaying again", uncertain, cause);
    }
}

static int sb_replay_run(
    const char *host, uint16_t port, int32_t use_tls, const char *sas_token,
    const char *entity_path, bool dead_letters, const char *session_id, const char *target_path, const char *target_sas_token,
    sb_replay_item *items, size_t count, uint32_t timeout_ms, char *detail, size_t detail_cap
) {
    detail[0] = '\0';
    sb_amqp_ctx ctx;
    if (sb_ctx_open(&ctx, host, port, use_tls, timeout_ms, detail, detail_cap) != 0) return -1;

    pn_session_t *ssn = pn_session(ctx.driver.connection);
    pn_session_open(ssn);
    sb_replay r = {
        .kind = dead_letters ? "dead-letter" : "waiting",
        .max_scan = dead_letters ? SB_REPLAY_MAX_DEAD_SCAN : SB_REPLAY_MAX_WAITING_SCAN,
        .items = items,
        .count = count,
        .item_ms = timeout_ms > 0 ? timeout_ms : 10000,
    };
    r.found = (sb_replay_item **)calloc(count, sizeof(*r.found));
    if (!r.found) sb_replay_fail(&ctx, "out of memory");
    const sb_grant grants[] = { { entity_path, sas_token }, { target_path, target_sas_token } };
    if (ctx.failed || sb_cbs_auth(&ctx, ssn, host, grants, 2) != 0) {
        snprintf(detail, detail_cap, "%s", ctx.err);
        free(r.found);
        sb_ctx_close(&ctx);
        return -1;
    }

    if (session_id) {
        r.rx = sb_session_link(ssn, 0, entity_path, session_id, r.item_ms);
        if (sb_await_session(&ctx, r.rx, r.item_ms) == SB_SESSION_HELD) r.last_arrival_ms = now_ms();
        else if (!ctx.failed) sb_replay_fail(&ctx, "the session is in use");
    } else {
        char address[512];
        snprintf(address, sizeof(address), "%s%s", entity_path, dead_letters ? "/$DeadLetterQueue" : "");
        r.rx = pn_receiver(ssn, "replay-rx");
        pn_terminus_set_address(pn_link_source(r.rx), address);
        // With settle-mode "second" the broker confirms the removal of the original.
        pn_link_set_rcv_settle_mode(r.rx, PN_RCV_SECOND);
        pn_link_open(r.rx);
    }
    sb_replay_grant(&r, count < SB_REPLAY_MAX_WINDOW ? (uint32_t)count : SB_REPLAY_MAX_WINDOW);

    if (target_path) {
        r.tx = pn_sender(ssn, "replay-tx");
        pn_terminus_set_address(pn_link_target(r.tx), target_path);
        pn_link_open(r.tx);
    }

    while (!ctx.failed) {
        pn_event_t *ev;
        while (!ctx.failed && (ev = pn_connection_driver_next_event(&ctx.driver)) != NULL) {
            if (!sb_check_remote_error(&ctx, ev)) sb_replay_on_event(&ctx, &r, ev);
        }
        if (ctx.failed || !sb_replay_step(&ctx, &r, r.item_ms / 4)) break;
        sb_ctx_pump(&ctx);
    }
    bool stopped = ctx.failed || r.stop[0];

    sb_release_locks(&ctx, r.rx);
    const char *cause = r.stop[0] ? r.stop : ctx.err[0] ? ctx.err : target_path ? "replay failed" : "deleting failed";
    size_t uncertain = 0, unanswered = 0;
    for (size_t i = 0; i < r.next; i++) {
        sb_replay_item *item = r.found[i];
        if (item->result == SB_REPLAY_NOT_TRIED) item->result = SB_REPLAY_UNCERTAIN;
        if (item->result != SB_REPLAY_UNCERTAIN) continue;
        uncertain++;
        if (item->phase == SB_ITEM_SENT) unanswered++;
    }
    sb_describe_stop(detail, detail_cap, !stopped ? r.refusal : cause, uncertain, unanswered, target_path != NULL);
    for (size_t i = 0; i < count; i++) pn_message_free(items[i].copy);
    free(r.found);
    sb_sb_free(&r.arriving);
    sb_ctx_close(&ctx);
    return stopped ? -1 : 0;
}

int32_t sb_amqp_replay_dlq(
    const char *host, uint16_t port, int32_t use_tls,
    const char *sas_token,
    const char *entity_path, const char *target_path, const char *target_sas_token,
    uint64_t target_seq, int32_t has_override,
    const char *override_message_id, const char *override_correlation_id,
    const char *override_session_id, const char *override_content_type, const char *override_subject,
    const char *override_props, size_t override_props_len,
    const char *override_body, size_t override_body_len, int32_t override_keep_body,
    uint32_t timeout_ms,
    uint8_t *err_buf, size_t err_cap, uint32_t *err_len
) {
    if (!host || !entity_path || !target_path || !err_buf || !err_len) {
        return write_err(err_buf, err_cap, err_len, "invalid arguments to sb_amqp_replay_dlq");
    }
    sb_override change = {
        .message_id = override_message_id,
        .correlation_id = override_correlation_id,
        .session_id = override_session_id,
        .content_type = override_content_type,
        .subject = override_subject,
        .props = override_props,
        .props_len = override_props_len,
        .body = override_body,
        .body_len = override_body_len,
        .keep_body = override_keep_body != 0,
    };
    sb_replay_item item = { .seq = target_seq, .change = has_override ? &change : NULL };
    char detail[900];
    sb_replay_run(host, port, use_tls, sas_token, entity_path, true, NULL, target_path, target_sas_token, &item, 1, timeout_ms, detail, sizeof(detail));
    if (item.result != SB_REPLAY_DONE) return write_err(err_buf, err_cap, err_len, detail);
    *err_len = 0;
    err_buf[0] = '\0';
    return 0;
}

int32_t sb_amqp_replay_many(
    const char *host, uint16_t port, int32_t use_tls, const char *sas_token,
    const char *entity_path, const char *target_path, const char *target_sas_token,
    const uint64_t *seqs, size_t count, const char *new_ids,
    const char *props, size_t props_len,
    const char *bodies, size_t bodies_len, const uint64_t *body_lens, size_t body_lens_len, uint32_t timeout_ms,
    uint8_t *results, size_t results_cap,
    uint8_t *err_buf, size_t err_cap, uint32_t *err_len
) {
    if (!host || !entity_path || !target_path || !seqs || !new_ids || !results || count == 0 || results_cap < count || !body_lens || body_lens_len != count || !err_buf || !err_len) {
        return write_err(err_buf, err_cap, err_len, "invalid arguments to sb_amqp_replay_many");
    }
    sb_replay_item *items = (sb_replay_item *)calloc(count, sizeof(*items));
    sb_override *changes = (sb_override *)calloc(count, sizeof(*changes));
    char *ids = strdup(new_ids);
    char detail[900] = "out of memory";
    int rc = -1;
    if (items && changes && ids) {
        char *line = ids;
        size_t body_at = 0;
        for (size_t i = 0; i < count; i++) {
            char *end = line + strcspn(line, "\n");
            char *next = *end ? end + 1 : end;
            *end = '\0';
            changes[i] = (sb_override){ .message_id = line, .props = props, .props_len = props_len, .keep_body = true };
            if (body_lens[i] != UINT64_MAX && body_lens[i] <= bodies_len - body_at) {
                changes[i].keep_body = false;
                changes[i].body = bodies + body_at;
                changes[i].body_len = (size_t)body_lens[i];
                body_at += (size_t)body_lens[i];
            }
            items[i] = (sb_replay_item){ .seq = seqs[i], .change = &changes[i] };
            line = next;
        }
        rc = sb_replay_run(host, port, use_tls, sas_token, entity_path, true, NULL, target_path, target_sas_token, items, count, timeout_ms, detail, sizeof(detail));
        for (size_t i = 0; i < count; i++) results[i] = items[i].result;
    }
    free(ids);
    free(changes);
    free(items);
    if (rc != 0) return write_err(err_buf, err_cap, err_len, detail);
    return write_buf_len(err_buf, err_cap, err_len, detail, strlen(detail));
}

static pn_message_t *sb_deferred_request(uint64_t seq, const char *session_id) {
    pn_message_t *req = pn_message();
    pn_data_t *d = pn_message_body(req);
    pn_data_put_map(d);
    pn_data_enter(d);
    pn_data_put_string(d, pn_bytes(16, "sequence-numbers"));
    pn_data_put_array(d, false, PN_LONG);
    pn_data_enter(d);
    pn_data_put_long(d, (int64_t)seq);
    pn_data_exit(d);
    // 0 has the service delete the message as it hands it out.
    pn_data_put_string(d, pn_bytes(20, "receiver-settle-mode"));
    pn_data_put_uint(d, 0);
    if (session_id) sb_put_entry(d, "session-id", session_id);
    pn_data_exit(d);
    return req;
}

// How far apart the messages that are looked up together may be.
enum { SB_NOTE_SPAN = 50 };

typedef struct {
    uint64_t seq;
    bool asked;
    bool deferred;
    char session_id[513];  // Empty without one. Service Bus allows 128 characters.
} sb_delete_item;

typedef struct {
    sb_delete_item *items;
    size_t count;
} sb_delete_list;

static bool sb_note_item(void *user, pn_message_t *msg) {
    sb_delete_list *list = user;
    uint64_t seq = sb_message_sequence(msg);
    for (size_t i = 0; i < list->count; i++) {
        sb_delete_item *item = &list->items[i];
        if (item->seq != seq) continue;
        item->deferred = sb_annotation(msg, "x-opt-message-state") == SB_STATE_DEFERRED;
        const char *id = pn_message_get_group_id(msg);
        snprintf(item->session_id, sizeof(item->session_id), "%s", id ? id : "");
    }
    return false;
}

// Deletes the deferred ones of `list`, which are only given out by their numbers, and notes the
// sessions of the others. Returns false when nothing else can be deleted; `detail` then says why.
static bool sb_delete_deferred(
    const char *host, uint16_t port, int32_t use_tls, const char *sas_token, const char *entity_path,
    sb_delete_list *list, uint32_t timeout_ms, uint8_t *results, char *detail, size_t detail_cap
) {
    sb_amqp_ctx ctx;
    if (sb_ctx_open(&ctx, host, port, use_tls, timeout_ms, detail, detail_cap) != 0) return false;
    pn_session_t *ssn = pn_session(ctx.driver.connection);
    pn_session_open(ssn);
    bool ok = sb_cbs_auth(&ctx, ssn, host, &(sb_grant){ entity_path, sas_token }, 1) == 0;
    for (size_t i = 0; i < list->count && ok; i++) {
        if (list->items[i].asked) continue;
        uint64_t from = list->items[i].seq, last = from;
        for (size_t k = i; k < list->count; k++) {
            sb_delete_item *other = &list->items[k];
            if (other->seq < from || other->seq - from >= SB_NOTE_SPAN) continue;
            other->asked = true;
            if (other->seq > last) last = other->seq;
        }
        ok = sb_peek_messages(&ctx, ssn, entity_path, false, from, (uint32_t)(last - from + 1), SB_BUSY_RETRIES, sb_note_item, list) == 0;
    }
    const int64_t item_ms = timeout_ms > 0 ? timeout_ms : 10000;
    for (size_t i = 0; i < list->count && ok; i++) {
        sb_delete_item *item = &list->items[i];
        if (!item->deferred) continue;
        pn_link_t *held = NULL;
        if (item->session_id[0]) {
            held = sb_session_link(ssn, (uint32_t)i, entity_path, item->session_id, item_ms);
            // Within a session, the service only deletes what it hands out when the link says so. The
            // link gets no credit, so nothing else is handed out.
            pn_link_set_snd_settle_mode(held, PN_SND_SETTLED);
            // A queue without sessions can hold messages with a session ID too.
            if (sb_await_session(&ctx, held, item_ms) != SB_SESSION_HELD) {
                ok = ctx.failed && strstr(ctx.err, "not require sessions") != NULL;
                if (!ok) break;
                ctx.failed = false;
                ctx.err[0] = '\0';
                pn_link_close(held);
                held = NULL;
            }
        }
        bool sent = false, refused = false;
        ctx.deadline_ms = now_ms() + item_ms;
        pn_message_t *req = sb_deferred_request(item->seq, held ? item->session_id : NULL);
        pn_message_t *resp = sb_manage(&ctx, ssn, entity_path, "com.microsoft:receive-by-sequence-number", req, &sent, &refused);
        pn_message_free(req);
        if (resp) {
            results[i] = SB_REPLAY_DONE;
            pn_message_free(resp);
        } else if (refused && sb_is_not_there(&ctx)) {
            results[i] = SB_REPLAY_REFUSED;
            if (!detail[0]) snprintf(detail, detail_cap, "message #%llu is no longer there", (unsigned long long)item->seq);
        } else {
            if (sent && !refused) results[i] = SB_REPLAY_UNCERTAIN;
            ok = false;
        }
        if (held && ok) pn_link_close(held);
    }
    if (!ok) snprintf(detail, detail_cap, "%s", ctx.err[0] ? ctx.err : "deleting failed");
    sb_ctx_close(&ctx);
    return ok;
}

// Deletes those of `list` that are not decided yet, and only ones of the session when `session_id`
// is not NULL. Returns like sb_replay_run.
static int sb_delete_some(
    const char *host, uint16_t port, int32_t use_tls, const char *sas_token, const char *entity_path, bool dead_letters,
    const char *session_id, const sb_delete_list *list, uint32_t timeout_ms, uint8_t *results, char *detail, size_t detail_cap
) {
    sb_replay_item *items = (sb_replay_item *)calloc(list->count, sizeof(*items));
    if (!items) {
        snprintf(detail, detail_cap, "out of memory");
        return -1;
    }
    size_t n = 0;
    for (size_t i = 0; i < list->count; i++) {
        if (results[i] != SB_REPLAY_NOT_TRIED || (session_id && strcmp(list->items[i].session_id, session_id) != 0)) continue;
        items[n++].seq = list->items[i].seq;
    }
    char why[900] = "";
    int rc = n == 0 ? 0 : sb_replay_run(host, port, use_tls, sas_token, entity_path, dead_letters, session_id, NULL, NULL, items, n, timeout_ms, why, sizeof(why));
    if (rc != 0 || !detail[0]) snprintf(detail, detail_cap, "%s", why);
    for (size_t i = 0, k = 0; i < list->count && k < n; i++) {
        if (list->items[i].seq == items[k].seq && results[i] == SB_REPLAY_NOT_TRIED) results[i] = items[k++].result;
    }
    free(items);
    return rc;
}

int32_t sb_amqp_delete_many(
    const char *host, uint16_t port, int32_t use_tls, const char *sas_token, const char *entity_path, int32_t dead_letters,
    const uint64_t *seqs, size_t count, uint32_t timeout_ms, uint8_t *results, size_t results_cap,
    uint8_t *err_buf, size_t err_cap, uint32_t *err_len
) {
    if (!host || !entity_path || !seqs || !results || count == 0 || results_cap < count || !err_buf || !err_len) {
        return write_err(err_buf, err_cap, err_len, "invalid arguments to sb_amqp_delete_many");
    }
    sb_delete_list list = { .items = (sb_delete_item *)calloc(count, sizeof(sb_delete_item)), .count = count };
    if (!list.items) return write_err(err_buf, err_cap, err_len, "out of memory");
    memset(results, SB_REPLAY_NOT_TRIED, count);
    for (size_t i = 0; i < count; i++) list.items[i].seq = seqs[i];

    char detail[900] = "";
    int rc = -1;
    if (dead_letters || sb_delete_deferred(host, port, use_tls, sas_token, entity_path, &list, timeout_ms, results, detail, sizeof(detail))) {
        rc = sb_delete_some(host, port, use_tls, sas_token, entity_path, dead_letters != 0, NULL, &list, timeout_ms, results, detail, sizeof(detail));
        if (rc != 0 && sb_says_needs_session(detail)) {
            detail[0] = '\0';
            rc = 0;
            for (size_t i = 0; i < count && rc == 0; i++) {
                if (results[i] != SB_REPLAY_NOT_TRIED) continue;
                if (list.items[i].session_id[0]) {
                    rc = sb_delete_some(host, port, use_tls, sas_token, entity_path, false, list.items[i].session_id, &list, timeout_ms, results, detail, sizeof(detail));
                } else {
                    results[i] = SB_REPLAY_REFUSED;
                    if (!detail[0]) snprintf(detail, sizeof(detail), "message #%llu is no longer there", (unsigned long long)seqs[i]);
                }
            }
        }
    }
    free(list.items);
    if (rc != 0) return write_err(err_buf, err_cap, err_len, detail);
    return write_buf_len(err_buf, err_cap, err_len, detail, strlen(detail));
}

// Writes the state of a session in `answer` to `out`. Returns whether it has one.
static bool sb_read_state(pn_message_t *answer, uint8_t *out, size_t cap, uint32_t *out_len, bool *too_large) {
    pn_data_t *d = pn_message_body(answer);
    pn_data_rewind(d);
    if (!pn_data_next(d) || pn_data_type(d) != PN_MAP) return false;
    bool found = false;
    pn_bytes_t key;
    pn_data_enter(d);
    while (sb_next_map_entry(d, &key)) {
        if (!sb_bytes_eq(key, "session-state") || pn_data_type(d) != PN_BINARY) continue;
        pn_bytes_t state = pn_data_get_binary(d);
        *too_large = state.size > cap;
        if (*too_large) continue;
        memcpy(out, state.start, state.size);
        *out_len = (uint32_t)state.size;
        found = true;
    }
    pn_data_exit(d);
    return found;
}

int32_t sb_amqp_session_state(
    const char *host, uint16_t port, int32_t use_tls, const char *sas_token, const char *entity_path, const char *session_id,
    int32_t clear, uint32_t timeout_ms, uint8_t *out_buf, size_t out_cap, uint32_t *out_len, int32_t *found,
    uint8_t *err_buf, size_t err_cap, uint32_t *err_len
) {
    if (!host || !entity_path || !session_id || !out_buf || !out_len || !found || !err_buf || !err_len) {
        return write_err(err_buf, err_cap, err_len, "invalid arguments to sb_amqp_session_state");
    }
    *out_len = 0;
    *found = 0;
    sb_amqp_ctx ctx;
    char err[900] = "";
    if (sb_ctx_open(&ctx, host, port, use_tls, timeout_ms, err, sizeof(err)) != 0) return write_err(err_buf, err_cap, err_len, err);
    pn_session_t *ssn = pn_session(ctx.driver.connection);
    pn_session_open(ssn);
    const int64_t item_ms = timeout_ms > 0 ? timeout_ms : 10000;
    bool ok = false, too_large = false, unanswered = false;
    if (sb_cbs_auth(&ctx, ssn, host, &(sb_grant){ entity_path, sas_token }, 1) == 0) {
        pn_link_t *held = sb_session_link(ssn, 0, entity_path, session_id, item_ms);
        if (sb_await_session(&ctx, held, item_ms) == SB_SESSION_HELD) {
            pn_message_t *req = pn_message();
            pn_data_t *d = pn_message_body(req);
            pn_data_put_map(d);
            pn_data_enter(d);
            sb_put_entry(d, "session-id", session_id);
            if (clear) {
                pn_data_put_string(d, pn_bytes(13, "session-state"));
                pn_data_put_null(d);
            }
            pn_data_exit(d);
            bool sent = false, refused = false;
            ctx.deadline_ms = now_ms() + item_ms;
            pn_message_t *answer = sb_manage(&ctx, ssn, entity_path, clear ? "com.microsoft:set-session-state" : "com.microsoft:get-session-state", req, &sent, &refused);
            pn_message_free(req);
            if (answer && !clear) *found = sb_read_state(answer, out_buf, out_cap, out_len, &too_large) ? 1 : 0;
            ok = answer != NULL && !too_large;
            unanswered = clear && sent && !answer && !refused;
            pn_message_free(answer);
            pn_link_close(held);
        } else if (!ctx.err[0]) {
            snprintf(ctx.err, sizeof(ctx.err), "the session is in use");
        }
    }
    if (!ok) {
        const char *why = too_large ? "the state is too large to show" : ctx.err[0] ? ctx.err : clear ? "no answer" : "the state could not be read";
        snprintf(err, sizeof(err), "%s%s", unanswered ? "the state may or may not have been cleared: " : "", why);
    }
    sb_ctx_close(&ctx);
    if (!ok) return write_err(err_buf, err_cap, err_len, err);
    *err_len = 0;
    return 0;
}

// ── Emptying ──────────────────────────────────────────────────────────────────

enum { SB_PURGE_CREDIT = 100, SB_PURGE_CHECK_MS = 200 };

typedef struct {
    pn_link_t *rx;
    bool dead_letters;
    uint32_t max;
    uint32_t granted;  // Messages the broker may send in all. Never above `max`, so none is locked in vain.
    uint32_t accepted;
    uint32_t removed;  // Accepted messages whose deletion the broker confirmed.
    int64_t item_ms;
    int64_t last_progress_ms;
    bool checked;  // Whether the queue was looked at since the last progress.
    bool draining;
    bool by_session;
} sb_purge;

static void sb_purge_progress(sb_amqp_ctx *ctx, sb_purge *p) {
    p->last_progress_ms = now_ms();
    p->checked = false;
    if (!p->draining || p->by_session) ctx->deadline_ms = p->last_progress_ms + p->item_ms;
}

static void sb_purge_accept(sb_amqp_ctx *ctx, sb_purge *p) {
    pn_delivery_t *d;
    while ((d = pn_link_current(p->rx)) != NULL && !pn_delivery_partial(d)) {
        pn_delivery_update(d, PN_ACCEPTED);
        pn_link_advance(p->rx);
        p->accepted++;
        if (!p->draining && p->granted < p->max) {
            pn_link_flow(p->rx, 1);
            p->granted++;
        }
        sb_purge_progress(ctx, p);
    }
    if (d && pn_delivery_pending(d) > 0) {
        sb_drop_bytes(p->rx);
        sb_purge_progress(ctx, p);
    }
}

static void sb_purge_on_event(sb_amqp_ctx *ctx, sb_purge *p, pn_event_t *ev) {
    pn_event_type_t et = pn_event_type(ev);
    if (et == PN_LINK_REMOTE_OPEN && pn_event_link(ev) == p->rx) sb_purge_progress(ctx, p);
    if (et != PN_DELIVERY || pn_event_link(ev) != p->rx) return;

    pn_delivery_t *dlv = pn_event_delivery(ev);
    if (pn_delivery_updated(dlv)) {
        uint64_t state = pn_delivery_remote_state(dlv);
        if (state == PN_ACCEPTED || (state == 0 && pn_delivery_settled(dlv))) {
            pn_delivery_settle(dlv);
            p->removed++;
            sb_purge_progress(ctx, p);
        } else if (state != 0) {
            ctx->failed = true;
            snprintf(ctx->err, sizeof(ctx->err), "the broker refused to delete a message");
            return;
        }
    }
    sb_purge_accept(ctx, p);
}

// Few, as each may be large.
enum { SB_LOOK_AT = 20 };

typedef struct {
    uint32_t all;
    uint32_t free;  // Neither set aside by a receiver nor scheduled, so a receiver can get them.
} sb_glance;

static bool sb_count_message(void *user, pn_message_t *msg) {
    sb_glance *g = user;
    int64_t state = sb_annotation(msg, "x-opt-message-state");
    g->all++;
    g->free += state != SB_STATE_DEFERRED && state != SB_STATE_SCHEDULED;
    return false;
}

// Looks at the first messages without locking them. Returns whether the broker answered.
static bool sb_look(sb_amqp_ctx *ctx, pn_session_t *ssn, const char *entity_path, bool dead_letters, int64_t item_ms, sb_glance *g) {
    *g = (sb_glance){0, 0};
    ctx->answer_ms = item_ms / 4;
    bool answered = sb_peek_messages(ctx, ssn, entity_path, dead_letters, 1, SB_LOOK_AT, 0, sb_count_message, g) == 0;
    if (!answered && (!ctx->failed || now_ms() >= ctx->deadline_ms)) {
        ctx->failed = false;
        ctx->err[0] = '\0';
    }
    ctx->deadline_ms = now_ms() + item_ms;
    return answered;
}

// Whether a peek shows that nothing is left. When it cannot tell, the answer is no.
static bool sb_looks_empty(sb_amqp_ctx *ctx, pn_session_t *ssn, const char *entity_path, bool dead_letters, int64_t item_ms) {
    sb_glance g;
    return sb_look(ctx, ssn, entity_path, dead_letters, item_ms, &g) && g.free == 0 && g.all < SB_LOOK_AT;
}

// No session is free any more. When messages are left all the same, this fails and says so.
static void sb_check_sessions_left(sb_amqp_ctx *ctx, pn_session_t *ssn, const char *entity_path, int64_t item_ms) {
    sb_glance g;
    if (!sb_look(ctx, ssn, entity_path, false, item_ms, &g) || g.free == 0) return;
    sb_replay_fail(ctx, "messages are left, as a receiver may be using their sessions");
}

static bool sb_purge_is_empty(sb_amqp_ctx *ctx, pn_session_t *ssn, const char *entity_path, sb_purge *p) {
    p->checked = true;
    bool empty = sb_looks_empty(ctx, ssn, entity_path, p->dead_letters, p->item_ms);
    // The peek has consumed the events of messages that came in meanwhile.
    if (!ctx->failed) sb_purge_accept(ctx, p);
    return empty && p->accepted == p->removed;
}

// Returns false once every message is deleted, or none has arrived for a while and the broker has
// stopped sending.
static bool sb_purge_step(sb_amqp_ctx *ctx, pn_session_t *ssn, const char *entity_path, sb_purge *p) {
    if (p->removed == p->max) return false;
    if (p->accepted > p->removed || p->last_progress_ms == 0) return true;
    if (pn_link_current(p->rx)) return true;  // The rest of a message is still to come.
    if (p->draining) return pn_link_credit(p->rx) > 0;
    int64_t quiet_ms = now_ms() - p->last_progress_ms;
    bool empty = quiet_ms > SB_PURGE_CHECK_MS && !p->checked && sb_purge_is_empty(ctx, ssn, entity_path, p);
    if (empty || (quiet_ms > p->item_ms / 4 && p->accepted == p->removed)) {
        pn_link_drain(p->rx, 0);
        p->draining = true;
        ctx->deadline_ms = now_ms() + SB_DRAIN_WAIT_MS;
    }
    return true;
}

static void sb_purge_run(sb_amqp_ctx *ctx, pn_session_t *ssn, const char *entity_path, sb_purge *p) {
    while (!ctx->failed) {
        pn_event_t *ev;
        while (!ctx->failed && (ev = pn_connection_driver_next_event(&ctx->driver)) != NULL) {
            if (!sb_check_remote_error(ctx, ev)) sb_purge_on_event(ctx, p, ev);
        }
        if (ctx->failed || !sb_purge_step(ctx, ssn, entity_path, p)) break;
        sb_ctx_pump(ctx);
    }
    sb_accept_late_drain(ctx, p->draining && p->accepted == p->removed);
}

// Empties one session after another. Sets *more when it ends because of the time, so that the user can
// stop in between.
static void sb_purge_sessions(sb_amqp_ctx *ctx, pn_session_t *ssn, const char *entity_path, sb_purge *p, uint32_t *more) {
    p->by_session = true;
    const int64_t end_ms = now_ms() + p->item_ms / 2;
    uint32_t fruitless = 0;
    for (uint32_t n = 0; p->removed < p->max; n++) {
        if (now_ms() > end_ms && p->removed > 0) {
            *more = 1;
            return;
        }
        // Taking one more session would lock it for nothing.
        if (fruitless == SB_FRUITLESS_SESSIONS) {
            sb_check_sessions_left(ctx, ssn, entity_path, p->item_ms);
            return;
        }
        p->rx = sb_session_link(ssn, n, entity_path, NULL, p->item_ms);
        sb_session_answer answer = sb_await_session(ctx, p->rx, p->item_ms);
        if (answer == SB_SESSION_FAILED) return;
        if (answer == SB_SESSION_NONE) {
            sb_check_sessions_left(ctx, ssn, entity_path, p->item_ms);
            return;
        }
        uint32_t before = p->removed, asked, round;
        do {
            round = p->removed;
            asked = p->max - p->accepted < SB_PURGE_CREDIT ? p->max - p->accepted : SB_PURGE_CREDIT;
            p->granted = p->accepted + asked;
            // The broker sends what the session has, up to this many, and then says that it is done.
            pn_link_drain(p->rx, (int)asked);
            p->draining = true;
            sb_purge_progress(ctx, p);
            sb_purge_run(ctx, ssn, entity_path, p);
        } while (!ctx->failed && p->removed - round == asked && p->removed < p->max && now_ms() < end_ms);
        if (ctx->failed) return;
        pn_link_close(p->rx);
        fruitless = p->removed == before ? fruitless + 1 : 0;
    }
}

int32_t sb_amqp_purge(
    const char *host, uint16_t port, int32_t use_tls, const char *sas_token, const char *entity_path, int32_t dead_letters,
    uint32_t max_count, uint32_t timeout_ms, uint32_t *removed, uint32_t *more,
    uint8_t *err_buf, size_t err_cap, uint32_t *err_len
) {
    if (!host || !entity_path || max_count == 0 || !removed || !more || !err_buf || !err_len) {
        return write_err(err_buf, err_cap, err_len, "invalid arguments to sb_amqp_purge");
    }
    *removed = 0;
    *more = 0;
    sb_amqp_ctx ctx;
    char err[900] = "";
    if (sb_ctx_open(&ctx, host, port, use_tls, timeout_ms, err, sizeof(err)) != 0) {
        return write_err(err_buf, err_cap, err_len, err);
    }
    pn_session_t *ssn = pn_session(ctx.driver.connection);
    pn_session_open(ssn);
    if (sb_cbs_auth(&ctx, ssn, host, &(sb_grant){ entity_path, sas_token }, 1) != 0) {
        int32_t rc = write_err(err_buf, err_cap, err_len, ctx.err);
        sb_ctx_close(&ctx);
        return rc;
    }

    sb_purge p = { .dead_letters = dead_letters != 0, .max = max_count, .item_ms = timeout_ms > 0 ? timeout_ms : 10000 };
    p.granted = max_count < SB_PURGE_CREDIT ? max_count : SB_PURGE_CREDIT;
    char address[512];
    snprintf(address, sizeof(address), "%s%s", entity_path, dead_letters ? "/$DeadLetterQueue" : "");
    p.rx = pn_receiver(ssn, "purge-rx");
    pn_terminus_set_address(pn_link_source(p.rx), address);
    // With settle-mode "second" the broker confirms each deletion.
    pn_link_set_rcv_settle_mode(p.rx, PN_RCV_SECOND);
    pn_link_flow(p.rx, (int)p.granted);
    pn_link_open(p.rx);
    sb_purge_run(&ctx, ssn, entity_path, &p);
    if (sb_wants_session(&ctx, p.rx)) sb_purge_sessions(&ctx, ssn, entity_path, &p, more);

    uint32_t unconfirmed = p.accepted - p.removed;
    bool failed = ctx.failed;
    if (unconfirmed > 0) {
        snprintf(err, sizeof(err), "the broker did not confirm the deletion of %u more (%s)", (unsigned)unconfirmed, ctx.err);
    } else if (failed) {
        snprintf(err, sizeof(err), "%s", ctx.err);
    }
    *removed = p.removed;
    sb_ctx_close(&ctx);
    if (failed) return write_err(err_buf, err_cap, err_len, err);
    *err_len = 0;
    err_buf[0] = '\0';
    return 0;
}

// ── Moving ────────────────────────────────────────────────────────────────────

// Copies on their way at once. After a lost connection it is unclear for up to this many whether
// they arrived.
enum { SB_MOVE_WINDOW = 10 };

typedef enum {
    SB_MOVE_FREE = 0,
    SB_MOVE_READY,   // received, and not copied yet
    SB_MOVE_SENT,    // the broker has not answered the copy yet
    SB_MOVE_COPIED,  // the copy arrived, and the removal of the original is not confirmed yet
    SB_MOVE_HELD,    // refused, or not tried because of a refusal
} sb_move_state;

typedef struct {
    sb_move_state state;
    uint64_t order;  // Of arrival. Copies are sent in this order.
    pn_delivery_t *original;
    pn_delivery_t *sent;
    pn_message_t *copy;
    uint64_t seq;
} sb_move_slot;

typedef struct {
    pn_link_t *rx;
    pn_link_t *tx;
    bool dead_letters;
    bool keep_reason;
    bool by_session;
    const char *id_prefix;  // Copies get IDs that start with this; empty to keep the original's.
    uint32_t max;
    uint32_t granted;  // Messages the broker may send in all. Never above `max`, so none is locked in vain.
    uint32_t moved;
    uint64_t arrivals;
    sb_strbuf arriving;
    sb_move_slot slots[SB_MOVE_WINDOW];
    int64_t item_ms;
    int64_t last_progress_ms;
    bool checked;  // Whether the queue was looked at since the last progress.
    bool draining;
    char refusal[512];
} sb_move;

static uint32_t sb_move_count(const sb_move *m, sb_move_state state) {
    uint32_t n = 0;
    for (size_t i = 0; i < SB_MOVE_WINDOW; i++) n += m->slots[i].state == state;
    return n;
}

static void sb_move_progress(sb_amqp_ctx *ctx, sb_move *m) {
    m->last_progress_ms = now_ms();
    m->checked = false;
    if (!m->draining || m->by_session) ctx->deadline_ms = m->last_progress_ms + m->item_ms;
}

static void sb_move_refuse(sb_move *m, sb_move_slot *slot, const char *why) {
    slot->state = SB_MOVE_HELD;
    if (!m->refusal[0]) snprintf(m->refusal, sizeof(m->refusal), "message #%llu: %s", (unsigned long long)slot->seq, why);
}

static void sb_move_receive(sb_amqp_ctx *ctx, sb_move *m) {
    pn_delivery_t *d;
    while ((d = pn_link_current(m->rx)) != NULL && pn_delivery_readable(d)) {
        sb_move_slot *slot = NULL;
        for (size_t i = 0; i < SB_MOVE_WINDOW && !slot; i++) if (m->slots[i].state == SB_MOVE_FREE) slot = &m->slots[i];
        // Credit is only given for free slots, so a broker that sends more is at fault.
        if (!slot) {
            sb_replay_fail(ctx, "the broker sent more messages than it was asked for");
            return;
        }
        if (pn_delivery_pending(d) > 0 || !pn_delivery_partial(d)) sb_move_progress(ctx, m);
        if (!sb_take_bytes(&m->arriving, d)) return;
        pn_link_advance(m->rx);
        *slot = (sb_move_slot){ .state = SB_MOVE_READY, .order = m->arrivals++, .original = d, .copy = pn_message() };
        if (sb_decode_arrived(&m->arriving, slot->copy)) slot->seq = sb_message_sequence(slot->copy);
        else sb_move_refuse(m, slot, "it could not be read");
    }
}

static int sb_move_prepare(const sb_move *m, sb_move_slot *slot) {
    char id[128];
    // The time tells messages apart that got the same number after the queue was created anew. A
    // second try gives the same ID, so that a queue that discards duplicates keeps one copy.
    snprintf(id, sizeof(id), "%s-%llu-%lld", m->id_prefix, (unsigned long long)slot->seq,
             (long long)sb_annotation(slot->copy, "x-opt-enqueued-time"));
    sb_override change = { .message_id = m->id_prefix[0] ? id : "", .keep_body = true };
    return sb_prepare_copy(slot->copy, &change, m->keep_reason);
}

static void sb_move_send(sb_move *m) {
    while (!m->refusal[0] && pn_link_credit(m->tx) > 0) {
        sb_move_slot *slot = NULL;
        for (size_t i = 0; i < SB_MOVE_WINDOW; i++) {
            sb_move_slot *s = &m->slots[i];
            if (s->state == SB_MOVE_READY && (!slot || s->order < slot->order)) slot = s;
        }
        if (!slot) return;
        char tag[24];
        snprintf(tag, sizeof(tag), "mv%llu", (unsigned long long)slot->order);
        if (sb_move_prepare(m, slot) != 0 || sb_send_message_on_link(m->tx, slot->copy, tag) != 0) {
            sb_move_refuse(m, slot, "failed to prepare the copy");
            return;
        }
        slot->sent = sb_last_sent(m->tx);
        slot->state = SB_MOVE_SENT;
        pn_message_free(slot->copy);
        slot->copy = NULL;
    }
}

static void sb_move_on_copy(sb_amqp_ctx *ctx, sb_move *m, sb_move_slot *slot, pn_delivery_t *dlv) {
    uint64_t state = pn_delivery_remote_state(dlv);
    if (state == 0 && !pn_delivery_settled(dlv)) return;
    char why[400];
    sb_rejection(dlv, why, sizeof(why));
    if (state == 0) {
        sb_replay_fail(ctx, "no outcome was given");
        return;
    }
    pn_delivery_settle(dlv);
    slot->sent = NULL;
    if (state == PN_ACCEPTED) {
        slot->state = SB_MOVE_COPIED;
        pn_delivery_update(slot->original, PN_ACCEPTED);
    } else {
        sb_move_refuse(m, slot, why);
    }
    sb_move_progress(ctx, m);
}

static void sb_move_on_removal(sb_amqp_ctx *ctx, sb_move *m, sb_move_slot *slot, pn_delivery_t *dlv) {
    uint64_t state = pn_delivery_remote_state(dlv);
    if (state == PN_ACCEPTED || (state == 0 && pn_delivery_settled(dlv))) {
        pn_delivery_settle(dlv);
        *slot = (sb_move_slot){ .state = SB_MOVE_FREE };
        m->moved++;
        if (!m->draining && !m->refusal[0] && m->granted < m->max) {
            pn_link_flow(m->rx, 1);
            m->granted++;
        }
        sb_move_progress(ctx, m);
    } else if (state != 0) {
        sb_replay_fail(ctx, "the broker refused to remove an original");
    }
}

static void sb_move_on_event(sb_amqp_ctx *ctx, sb_move *m, pn_event_t *ev) {
    pn_event_type_t et = pn_event_type(ev);
    if (et == PN_LINK_REMOTE_OPEN && pn_event_link(ev) == m->rx) sb_move_progress(ctx, m);
    if (et != PN_DELIVERY) return;
    pn_delivery_t *dlv = pn_event_delivery(ev);
    if (pn_delivery_updated(dlv)) {
        for (size_t i = 0; i < SB_MOVE_WINDOW; i++) {
            sb_move_slot *slot = &m->slots[i];
            if (slot->state == SB_MOVE_SENT && slot->sent == dlv) {
                sb_move_on_copy(ctx, m, slot, dlv);
                return;
            }
            if (slot->state == SB_MOVE_COPIED && slot->original == dlv) {
                sb_move_on_removal(ctx, m, slot, dlv);
                return;
            }
        }
    }
    if (pn_event_link(ev) == m->rx) sb_move_receive(ctx, m);
}

// Whether a peek shows that nothing is left. When it cannot tell, the answer is no.
static bool sb_move_is_empty(sb_amqp_ctx *ctx, pn_session_t *ssn, const char *entity_path, sb_move *m) {
    m->checked = true;
    bool empty = sb_looks_empty(ctx, ssn, entity_path, m->dead_letters, m->item_ms);
    // The peek has consumed the events of messages that came in meanwhile.
    if (!ctx->failed) sb_move_receive(ctx, m);
    return empty && sb_move_count(m, SB_MOVE_FREE) == SB_MOVE_WINDOW;
}

// Returns false once every message is moved, one was refused, or none has arrived for a while and
// the broker has stopped sending.
static bool sb_move_step(sb_amqp_ctx *ctx, pn_session_t *ssn, const char *entity_path, sb_move *m) {
    sb_move_send(m);
    if (sb_move_count(m, SB_MOVE_SENT) + sb_move_count(m, SB_MOVE_COPIED) > 0) return true;
    if (m->refusal[0] || m->moved == m->max) return false;
    if (sb_move_count(m, SB_MOVE_READY) > 0 || m->last_progress_ms == 0) return true;
    if (pn_link_current(m->rx)) return true;  // The rest of a message is still to come.
    if (m->draining) return pn_link_credit(m->rx) > 0;
    int64_t quiet_ms = now_ms() - m->last_progress_ms;
    bool empty = quiet_ms > SB_PURGE_CHECK_MS && !m->checked && sb_move_is_empty(ctx, ssn, entity_path, m);
    if (ctx->failed) return false;
    if (empty || (quiet_ms > m->item_ms / 4 && sb_move_count(m, SB_MOVE_FREE) == SB_MOVE_WINDOW)) {
        pn_link_drain(m->rx, 0);
        m->draining = true;
        ctx->deadline_ms = now_ms() + SB_DRAIN_WAIT_MS;
    }
    return true;
}

static void sb_move_run(sb_amqp_ctx *ctx, pn_session_t *ssn, const char *entity_path, sb_move *m) {
    while (!ctx->failed) {
        pn_event_t *ev;
        while (!ctx->failed && (ev = pn_connection_driver_next_event(&ctx->driver)) != NULL) {
            if (!sb_check_remote_error(ctx, ev)) sb_move_on_event(ctx, m, ev);
        }
        if (ctx->failed || !sb_move_step(ctx, ssn, entity_path, m)) break;
        sb_ctx_pump(ctx);
    }
    sb_accept_late_drain(ctx, m->draining && sb_move_count(m, SB_MOVE_FREE) == SB_MOVE_WINDOW);
}

// Like sb_purge_sessions.
static void sb_move_sessions(sb_amqp_ctx *ctx, pn_session_t *ssn, const char *entity_path, sb_move *m, uint32_t *more) {
    m->by_session = true;
    const int64_t end_ms = now_ms() + m->item_ms / 2;
    uint32_t fruitless = 0;
    for (uint32_t n = 0; m->moved < m->max; n++) {
        if (now_ms() > end_ms && m->moved > 0) {
            *more = 1;
            return;
        }
        // Taking one more session would lock it for nothing.
        if (fruitless == SB_FRUITLESS_SESSIONS) {
            sb_check_sessions_left(ctx, ssn, entity_path, m->item_ms);
            return;
        }
        m->rx = sb_session_link(ssn, n, entity_path, NULL, m->item_ms);
        sb_session_answer answer = sb_await_session(ctx, m->rx, m->item_ms);
        if (answer == SB_SESSION_FAILED) return;
        if (answer == SB_SESSION_NONE) {
            sb_check_sessions_left(ctx, ssn, entity_path, m->item_ms);
            return;
        }
        uint32_t before = m->moved, asked, round;
        do {
            round = m->moved;
            asked = m->max - m->moved < SB_MOVE_WINDOW ? m->max - m->moved : SB_MOVE_WINDOW;
            m->granted = m->moved + asked;
            pn_link_drain(m->rx, (int)asked);
            m->draining = true;
            sb_move_progress(ctx, m);
            sb_move_run(ctx, ssn, entity_path, m);
        } while (!ctx->failed && !m->refusal[0] && m->moved - round == asked && m->moved < m->max && now_ms() < end_ms);
        if (ctx->failed || m->refusal[0]) return;
        pn_link_close(m->rx);
        fruitless = m->moved == before ? fruitless + 1 : 0;
    }
}

int32_t sb_amqp_move(
    const char *host, uint16_t port, int32_t use_tls, const char *sas_token,
    const char *entity_path, int32_t dead_letters, const char *target_path, const char *target_sas_token,
    uint32_t max_count, const char *id_prefix, int32_t keep_reason, uint32_t timeout_ms,
    uint32_t *moved, uint32_t *uncertain, uint32_t *more,
    uint8_t *err_buf, size_t err_cap, uint32_t *err_len
) {
    if (!host || !entity_path || !target_path || !id_prefix || max_count == 0 || !moved || !uncertain || !more || !err_buf || !err_len) {
        return write_err(err_buf, err_cap, err_len, "invalid arguments to sb_amqp_move");
    }
    *moved = 0;
    *uncertain = 0;
    *more = 0;
    sb_amqp_ctx ctx;
    char err[900] = "";
    if (sb_ctx_open(&ctx, host, port, use_tls, timeout_ms, err, sizeof(err)) != 0) {
        return write_err(err_buf, err_cap, err_len, err);
    }
    pn_session_t *ssn = pn_session(ctx.driver.connection);
    pn_session_open(ssn);
    const sb_grant grants[] = { { entity_path, sas_token }, { target_path, target_sas_token } };
    if (sb_cbs_auth(&ctx, ssn, host, grants, 2) != 0) {
        int32_t rc = write_err(err_buf, err_cap, err_len, ctx.err);
        sb_ctx_close(&ctx);
        return rc;
    }

    sb_move m = {
        .dead_letters = dead_letters != 0,
        .keep_reason = keep_reason != 0,
        .id_prefix = id_prefix,
        .max = max_count,
        .granted = max_count < SB_MOVE_WINDOW ? max_count : SB_MOVE_WINDOW,
        .item_ms = timeout_ms > 0 ? timeout_ms : 10000,
    };
    char address[512];
    snprintf(address, sizeof(address), "%s%s", entity_path, dead_letters ? "/$DeadLetterQueue" : "");
    m.rx = pn_receiver(ssn, "move-rx");
    pn_terminus_set_address(pn_link_source(m.rx), address);
    // With settle-mode "second" the broker confirms the removal of each original.
    pn_link_set_rcv_settle_mode(m.rx, PN_RCV_SECOND);
    pn_link_flow(m.rx, (int)m.granted);
    pn_link_open(m.rx);
    m.tx = pn_sender(ssn, "move-tx");
    pn_terminus_set_address(pn_link_target(m.tx), target_path);
    pn_link_open(m.tx);

    sb_move_run(&ctx, ssn, entity_path, &m);
    if (sb_wants_session(&ctx, m.rx)) sb_move_sessions(&ctx, ssn, entity_path, &m, more);

    bool failed = ctx.failed || m.refusal[0];
    *moved = m.moved;
    *uncertain = sb_move_count(&m, SB_MOVE_SENT) + sb_move_count(&m, SB_MOVE_COPIED);
    if (failed) sb_release_locks(&ctx, m.rx);
    if (m.refusal[0]) snprintf(err, sizeof(err), "%s", m.refusal);
    else if (failed) snprintf(err, sizeof(err), "%s", ctx.err[0] ? ctx.err : "the move failed");
    for (size_t i = 0; i < SB_MOVE_WINDOW; i++) pn_message_free(m.slots[i].copy);
    sb_sb_free(&m.arriving);
    sb_ctx_close(&ctx);
    if (failed) return write_err(err_buf, err_cap, err_len, err);
    *err_len = 0;
    err_buf[0] = '\0';
    return 0;
}

// ── Sending many ──────────────────────────────────────────────────────────────

// Steps to the next field of `messages`, whose layout sb_amqp.h describes.
static bool sb_next_field(const uint8_t **at, const uint8_t *end, const char **start, size_t *len) {
    const uint8_t *p = *at;
    if (end - p < 5) return false;
    size_t n = (size_t)p[0] | (size_t)p[1] << 8 | (size_t)p[2] << 16 | (size_t)p[3] << 24;
    if (n > (size_t)(end - p) - 5 || p[4 + n] != '\0') return false;
    *start = (const char *)p + 4;
    *len = n;
    *at = p + 5 + n;
    return true;
}

static pn_message_t *sb_next_message(const uint8_t **at, const uint8_t *end) {
    enum { ID, CORRELATION, SESSION, CONTENT_TYPE, SUBJECT, PROPS, BODY, FIELDS };
    const char *field[FIELDS];
    size_t len[FIELDS];
    for (int i = 0; i < FIELDS; i++) {
        if (!sb_next_field(at, end, &field[i], &len[i])) return NULL;
    }
    return sb_new_message(field[ID], field[CORRELATION], field[SESSION], field[CONTENT_TYPE], field[SUBJECT],
                          field[PROPS], len[PROPS], field[BODY], len[BODY]);
}

// Whether the service refused a message only because it has too much to do. It did not keep it.
static bool sb_is_busy(pn_delivery_t *dlv) {
    if (pn_delivery_remote_state(dlv) != PN_REJECTED) return false;
    const char *name = pn_condition_get_name(pn_disposition_condition(pn_delivery_remote(dlv)));
    return name && strcmp(name, "com.microsoft:server-busy") == 0;
}

// Sends the encoded message `data` on `tx` and waits for the verdict, which goes to `result`, with
// the reason of a refusal in `why`. A busy service is asked again. Returns non-zero when no other
// message can be sent; ctx->err then says why.
static int sb_send_encoded(sb_amqp_ctx *ctx, pn_link_t *tx, pn_bytes_t data, uint8_t *result, char *why, size_t why_cap) {
    bool sent = false;
    uint32_t tries = 0;
    int64_t send_at_ms = 0;
    ctx->deadline_ms = now_ms() + ctx->answer_ms;
    for (;;) {
        pn_event_t *ev;
        while ((ev = pn_connection_driver_next_event(&ctx->driver)) != NULL) {
            if (sb_check_remote_error(ctx, ev)) goto failed;
            if (!sent || pn_event_type(ev) != PN_DELIVERY || pn_event_link(ev) != tx) continue;
            pn_delivery_t *dlv = pn_event_delivery(ev);
            if (!pn_delivery_updated(dlv)) continue;
            uint64_t state = pn_delivery_remote_state(dlv);
            if ((state == 0 && !pn_delivery_settled(dlv)) || state == PN_RECEIVED) continue;
            if (state == 0) {
                snprintf(ctx->err, sizeof(ctx->err), "no outcome was given");
                goto failed;
            }
            bool busy = sb_is_busy(dlv);
            sb_rejection(dlv, why, why_cap);
            pn_delivery_settle(dlv);
            if (!busy) {
                *result = state == PN_ACCEPTED ? SB_SEND_DONE : SB_SEND_REFUSED;
                return 0;
            }
            sent = false;
            if (tries > SB_BUSY_RETRIES) {
                snprintf(ctx->err, sizeof(ctx->err), "too many requests right now; try again in a moment");
                goto failed;
            }
            send_at_ms = now_ms() + ((ctx->answer_ms / 10) << (tries - 1));
            ctx->deadline_ms = send_at_ms + ctx->answer_ms;
        }
        if (!sent && now_ms() >= send_at_ms && pn_link_credit(tx) > 0) {
            // A broker drops the link over a message that is too large, so it is not sent.
            uint64_t max = pn_link_remote_max_message_size(tx);
            if (max > 0 && (uint64_t)data.size > max) {
                *result = SB_SEND_REFUSED;
                snprintf(why, why_cap, "it is larger than the %llu bytes that the target accepts", (unsigned long long)max);
                return 0;
            }
            uint64_t tag = ++ctx->sent_count;
            pn_delivery(tx, pn_dtag((const char *)&tag, sizeof(tag)));
            pn_link_send(tx, data.start, data.size);
            pn_link_advance(tx);
            sent = true;
            tries++;
        }
        if (sb_ctx_pump(ctx) != 0) goto failed;
    }

failed:
    if (sent) *result = SB_SEND_UNCERTAIN;
    return -1;
}

static int sb_send_one(sb_amqp_ctx *ctx, pn_link_t *tx, pn_message_t *msg, uint8_t *result, char *why, size_t why_cap) {
    pn_rwbytes_t encoded = {0, NULL};
    sb_ssize size = pn_message_encode2(msg, &encoded);
    int rc = 0;
    if (size < 0) {
        *result = SB_SEND_REFUSED;
        snprintf(why, why_cap, "failed to encode the message");
    } else {
        rc = sb_send_encoded(ctx, tx, pn_bytes((size_t)size, encoded.start), result, why, why_cap);
    }
    free(encoded.start);
    return rc;
}

int32_t sb_amqp_send_many(
    const char *host, uint16_t port, int32_t use_tls, const char *sas_token, const char *entity_path,
    const uint8_t *messages, size_t messages_len, size_t count, uint32_t timeout_ms,
    uint8_t *results, size_t results_cap, uint8_t *err_buf, size_t err_cap, uint32_t *err_len
) {
    if (!host || !entity_path || !messages || !results || results_cap < count || !err_buf || !err_len) {
        return write_err(err_buf, err_cap, err_len, "invalid arguments to sb_amqp_send_many");
    }
    memset(results, SB_SEND_NOT_TRIED, count);

    sb_amqp_ctx ctx;
    char err[512] = "";
    if (sb_ctx_open(&ctx, host, port, use_tls, timeout_ms, err, sizeof(err)) != 0) {
        return write_err(err_buf, err_cap, err_len, err);
    }
    pn_session_t *ssn = pn_session(ctx.driver.connection);
    pn_session_open(ssn);
    if (sb_cbs_auth(&ctx, ssn, host, &(sb_grant){ entity_path, sas_token }, 1) != 0) {
        int32_t rc = write_err(err_buf, err_cap, err_len, ctx.err);
        sb_ctx_close(&ctx);
        return rc;
    }
    pn_link_t *tx = pn_sender(ssn, "many-tx");
    pn_terminus_set_address(pn_link_target(tx), entity_path);
    pn_link_open(tx);

    const uint8_t *at = messages, *end = messages + messages_len;
    char refusal[400] = "";
    bool failed = false;
    for (size_t i = 0; i < count && !failed; i++) {
        pn_message_t *msg = sb_next_message(&at, end);
        if (!msg) {
            snprintf(ctx.err, sizeof(ctx.err), "failed to encode the message");
            failed = true;
            break;
        }
        char why[400] = "";
        failed = sb_send_one(&ctx, tx, msg, &results[i], why, sizeof(why)) != 0;
        if (results[i] == SB_SEND_REFUSED && !refusal[0]) snprintf(refusal, sizeof(refusal), "%s", why);
        pn_message_free(msg);
    }
    sb_ctx_close(&ctx);
    if (failed) return write_err(err_buf, err_cap, err_len, ctx.err[0] ? ctx.err : "sending failed");
    write_err(err_buf, err_cap, err_len, refusal);
    return 0;
}

// ── Copying to another namespace ──────────────────────────────────────────────

// Opens the connection all the way, so that a target that will not take the messages is known before
// any is read, and so that the connection can be kept alive.
static bool sb_copy_wait_for_credit(sb_amqp_ctx *ctx, pn_link_t *tx) {
    ctx->deadline_ms = now_ms() + ctx->answer_ms;
    while (!ctx->failed && pn_link_credit(tx) <= 0) {
        pn_event_t *ev;
        while ((ev = pn_connection_driver_next_event(&ctx->driver)) != NULL) {
            if (sb_check_remote_error(ctx, ev)) return false;
        }
        if (pn_link_credit(tx) <= 0) sb_ctx_pump(ctx);
    }
    return !ctx->failed;
}

static int sb_copy_prepare(pn_message_t *msg, const char *id_prefix) {
    char id[128];
    // As in sb_move_prepare: a second try gives the same ID.
    snprintf(id, sizeof(id), "%s-%llu-%lld", id_prefix, (unsigned long long)sb_message_sequence(msg),
             (long long)sb_annotation(msg, "x-opt-enqueued-time"));
    sb_override change = { .message_id = id_prefix[0] ? id : "", .keep_body = true };
    return sb_prepare_copy(msg, &change, false);
}

// How far apart the messages that are read together may be. They stay in memory until they are
// sent, and each may be large.
enum { SB_COPY_READ_SPAN = 10 };

typedef struct {
    uint64_t seq;
    bool asked;
    pn_message_t *found;
} sb_copy_item;

typedef struct {
    sb_copy_item *items;
    size_t count;
} sb_copy_list;

static bool sb_copy_keep(void *user, pn_message_t *msg) {
    sb_copy_list *list = user;
    uint64_t seq = sb_message_sequence(msg);
    for (size_t i = 0; i < list->count; i++) {
        sb_copy_item *item = &list->items[i];
        if (item->seq != seq || !item->asked || item->found) continue;
        item->found = msg;
        return true;
    }
    return false;
}

// Reads the first of `items`, and others that come shortly after it in the source.
static int sb_copy_read(sb_amqp_ctx *ctx, pn_session_t *ssn, const char *entity_path, bool is_dlq, sb_copy_item *items, size_t count) {
    uint64_t from = items[0].seq, last = from;
    for (size_t i = 0; i < count; i++) {
        if (items[i].asked || items[i].seq < from || items[i].seq - from >= SB_COPY_READ_SPAN) continue;
        items[i].asked = true;
        if (items[i].seq > last) last = items[i].seq;
    }
    sb_copy_list list = {items, count};
    return sb_peek_messages(ctx, ssn, entity_path, is_dlq, from, (uint32_t)(last - from + 1), SB_BUSY_RETRIES, sb_copy_keep, &list);
}

int32_t sb_amqp_copy_to(
    const char *host, uint16_t port, int32_t use_tls, const char *sas_token, const char *entity_path, int32_t dead_letters,
    const char *target_host, uint16_t target_port, int32_t target_use_tls, const char *target_sas_token, const char *target_path,
    const uint64_t *seqs, size_t count, const char *id_prefix, uint32_t timeout_ms, uint8_t *results, size_t results_cap,
    uint8_t *err_buf, size_t err_cap, uint32_t *err_len
) {
    if (!host || !entity_path || !target_host || !target_path || !seqs || !id_prefix || !results || count == 0 ||
        results_cap < count || !err_buf || !err_len) {
        return write_err(err_buf, err_cap, err_len, "invalid arguments to sb_amqp_copy_to");
    }
    memset(results, SB_SEND_NOT_TRIED, count);
    sb_copy_item *items = calloc(count, sizeof(*items));
    if (!items) return write_err(err_buf, err_cap, err_len, "out of memory");
    for (size_t i = 0; i < count; i++) items[i].seq = seqs[i];
    char detail[900] = "";
    char cause[600] = "";
    sb_amqp_ctx source, target;
    memset(&target, 0, sizeof(target));
    target.fd = -1;

    bool stopped = true;
    pn_session_t *from = NULL, *to = NULL;
    pn_link_t *tx = NULL;
    if (sb_ctx_open(&source, host, port, use_tls, timeout_ms, cause, sizeof(cause)) != 0) {
        snprintf(detail, sizeof(detail), "the source namespace: %s", cause);
    } else {
        from = pn_session(source.driver.connection);
        pn_session_open(from);
        if (sb_cbs_auth(&source, from, host, &(sb_grant){ entity_path, sas_token }, 1) != 0) {
            snprintf(detail, sizeof(detail), "the source namespace: %s", source.err);
        } else if (sb_ctx_open(&target, target_host, target_port, target_use_tls, timeout_ms, cause, sizeof(cause)) != 0) {
            snprintf(detail, sizeof(detail), "the target namespace: %s", cause);
        } else {
            target.idle = &source;
            to = pn_session(target.driver.connection);
            pn_session_open(to);
            if (sb_cbs_auth(&target, to, target_host, &(sb_grant){ target_path, target_sas_token }, 1) != 0) {
                snprintf(detail, sizeof(detail), "the target namespace: %s", target.err);
            } else {
                tx = pn_sender(to, "copy-tx");
                pn_terminus_set_address(pn_link_target(tx), target_path);
                pn_link_open(tx);
                if (!sb_copy_wait_for_credit(&target, tx)) {
                    snprintf(detail, sizeof(detail), "the target namespace: %s", target.err);
                } else {
                    source.idle = &target;
                    stopped = false;
                }
            }
        }
    }

    for (size_t i = 0; i < count && !stopped; i++) {
        if (!items[i].asked && sb_copy_read(&source, from, entity_path, dead_letters != 0, &items[i], count - i) != 0) {
            snprintf(detail, sizeof(detail), "the source namespace: %s", source.err);
            stopped = true;
            break;
        }
        pn_message_t *msg = items[i].found;
        if (!msg || sb_annotation(msg, "x-opt-message-state") == SB_STATE_SCHEDULED) {
            results[i] = SB_COPY_GONE;
        } else {
            char why[400] = "failed to prepare the copy";
            results[i] = SB_SEND_REFUSED;
            if (sb_copy_prepare(msg, id_prefix) == 0) {
                results[i] = SB_SEND_NOT_TRIED;
                stopped = sb_send_one(&target, tx, msg, &results[i], why, sizeof(why)) != 0;
            }
            if (stopped) {
                snprintf(detail, sizeof(detail), "the target namespace: %s", target.err[0] ? target.err : "sending failed");
            } else if (results[i] == SB_SEND_REFUSED && !detail[0]) {
                snprintf(detail, sizeof(detail), "message #%llu: %s", (unsigned long long)seqs[i], why);
            }
        }
        if (msg) pn_message_free(msg);
        items[i].found = NULL;
    }
    for (size_t i = 0; i < count; i++) if (items[i].found) pn_message_free(items[i].found);
    free(items);

    source.idle = NULL;
    target.idle = NULL;
    sb_ctx_close(&target);
    sb_ctx_close(&source);
    if (stopped) return write_err(err_buf, err_cap, err_len, detail);
    return write_buf_len(err_buf, err_cap, err_len, detail, strlen(detail));
}
