// Loopback AMQP broker for tests: one queue with a dead-letter queue, peek-lock semantics,
// `$management` peeks, CBS tokens.
// It serves one connection at a time on its own thread.

#ifndef __APPLE__
#define _DEFAULT_SOURCE  // -std=c11 hides clock_gettime and usleep on Linux
#endif

#include <arpa/inet.h>
#include <errno.h>
#include <math.h>
#include <fcntl.h>
#include <netinet/in.h>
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
#include <proton/terminus.h>
#include <proton/transport.h>
#include <pthread.h>
#include <stdarg.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

enum { RELEASES_PER_TURN = 20, DRAIN_TURNS = 10 };
enum { MAX_DLQ = 6000, MAX_AUDIENCES = 8, MAX_SENDERS = 8 };
enum { FLAG_REQUIRE_TOKENS = 1, FLAG_REJECT_SENDS = 2, FLAG_IGNORE_COMPLETION = 4, FLAG_IGNORE_SENDS = 8, FLAG_DETECT_DUPLICATES = 16,
       FLAG_BINARY_BODY = 32, FLAG_LIST_BODY = 64, FLAG_LONG_DESCRIPTION = 128, FLAG_ALTERNATE_STATUS = 256,
       FLAG_SLOW_RELEASES = 512, FLAG_SHORT_PEEKS = 1024, FLAG_PAUSING = 2048, FLAG_SECOND_SCHEDULED = 4096,
       FLAG_REJECT_THIRD = 8192, FLAG_STALLING = 16384,
       FLAG_TRICKLED_RELEASES = 32768, FLAG_IDLE_LIMIT = 65536, FLAG_ODD_PROPS = 131072, FLAG_BUSY_CANCELS = 262144,
       FLAG_SESSIONS = 524288, FLAG_THIRD_DEFERRED = 1048576, FLAG_FORWARDS = 2097152 };
enum { TRICKLE_MS = 100 };
enum { STALL_AFTER = 100000, STALL_MS = 600 };
enum { MAX_SCHEDULED = 64, FIRST_SCHEDULED_SEQ = 1001, TWICE_CANCELLED_SEQ = 777 };
enum { PAUSE_AFTER = 100, PAUSE_MS = 400 };
enum { BUSY_PEEKS_SHIFT = 22 };  // the upper bits of the flags are a count
enum { IDLE_LIMIT_MS = 600, MAX_SEEN = 256 };
enum { SHORT_PEEK = 10 };
enum { SESSIONS = 3, DEFERRED_SEQ = 3 };
static const char SESSION_FILTER[] = "com.microsoft:session-filter";
enum { STAT_REMAINING = 0, STAT_LOCKED = 1, STAT_COPIES = 2, STAT_DISCARDED = 3, STAT_DLQ_SENT = 4, STAT_PEEKS = 5, STAT_SCHEDULED = 6, STAT_WAITING = 7, STAT_OUT_OF_ORDER = 8, STAT_WAITING_LOCKED = 9, STAT_CONNECTIONS = 10 };

typedef enum { MSG_AVAILABLE, MSG_LOCKED, MSG_REMOVED } msg_state;

typedef struct {
    pthread_t thread;
    pthread_mutex_t mu;
    int listen_fd;
    uint32_t dlq_count;
    uint32_t active_count;
    uint32_t body_size;
    uint32_t credit_delay_ms;
    uint32_t flags;
    bool stopping;
    uint32_t finished_connections;
    bool serving;
    msg_state dlq[MAX_DLQ + 1];
    msg_state active[MAX_DLQ + 1];
    uint32_t copies;
    uint32_t discarded;
    unsigned last_copy_seq;
    uint32_t out_of_order;
    char seen[MAX_SEEN][128];
    uint32_t seen_count;
    char copied[8192];
    uint32_t busy_answers;
    uint32_t busy_sends;
    uint32_t dlq_sent;
    uint32_t peeks;
    int64_t paused_until_ms;
    uint32_t scheduled_count;
    bool cancelled[MAX_SCHEDULED];
    bool stuck[MAX_SCHEDULED];
    bool held[SESSIONS];
    bool stateless[SESSIONS];  // Session 1 has a state until a client clears it.
} broker;

typedef struct {
    pn_link_t *link;
    int64_t credit_at_ms;
    bool credited;
} client_sender;

typedef struct {
    broker *b;
    pn_connection_driver_t driver;
    pn_link_t *queue_out;
    bool from_dlq;
    int session;  // Which one queue_out holds, plus 1, or 0.
    uint32_t releases[MAX_DLQ];
    uint32_t releases_due;
    uint32_t releases_done;
    int drain_turns;
    int64_t trickle_at_ms;
    pn_delivery_t *release_deliveries[MAX_DLQ];
    pn_link_t *cbs_out;
    pn_link_t *cbs_in;
    pn_link_t *mgmt_out;
    pn_message_t *mgmt_reply;
    int cbs_replies_due;
    client_sender senders[MAX_SENDERS];
    int sender_count;
    char audiences[MAX_AUDIENCES][256];
    int audience_count;
    uint64_t next_tag;
    bool client_closed;
    char *arriving;  // The part of a client's message that has arrived.
    size_t arriving_len;
    size_t written;
    int64_t stalled_until_ms;
} conn_state;

static int64_t mono_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (int64_t)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

static void put_str(pn_data_t *d, const char *s) { pn_data_put_string(d, pn_bytes(strlen(s), s)); }
static void put_sym(pn_data_t *d, const char *s) { pn_data_put_symbol(d, pn_bytes(strlen(s), s)); }
static pn_atom_t str_atom(const char *s) {
    pn_atom_t a = {.type = PN_STRING, .u.as_bytes = pn_bytes(strlen(s), s)};
    return a;
}

static void put_body(const broker *b, pn_message_t *m, uint32_t seq) {
    pn_data_t *body = pn_message_body(m);
    if (b->flags & FLAG_LIST_BODY) {
        pn_data_put_list(body);
        pn_data_enter(body);
        pn_data_put_int(body, 42);
        pn_data_exit(body);
        return;
    }
    pn_message_set_inferred(m, true);
    if (b->flags & FLAG_BINARY_BODY) {
        pn_data_put_binary(body, pn_bytes(5, "\xff\xfe\x00\x01!"));
        return;
    }
    char json[32];
    snprintf(json, sizeof json, "{\"n\":%u}", seq);
    size_t n = strlen(json);
    size_t size = b->body_size > n ? b->body_size : n;
    char *text = malloc(size);
    memset(text, ' ', size);
    memcpy(text, json, n);
    pn_data_put_binary(body, pn_bytes(size, text));
    free(text);
}

static pn_message_t *make_message(const broker *b, uint32_t seq, bool dead) {
    char id[32], corr[32];
    snprintf(id, sizeof id, "msg-%u", seq);
    snprintf(corr, sizeof corr, "corr-%u", seq);

    pn_message_t *m = pn_message();
    pn_message_set_id(m, str_atom(id));
    pn_message_set_correlation_id(m, str_atom(corr));
    pn_message_set_subject(m, "OrderCreated");
    pn_message_set_reply_to(m, "replies");
    pn_message_set_address(m, "order-service");
    char session[16] = "session-7";
    if (b->flags & FLAG_SESSIONS) snprintf(session, sizeof session, "s%u", (seq - 1) % SESSIONS);
    pn_message_set_group_id(m, session);
    pn_message_set_content_type(m, "application/json");
    pn_message_set_ttl(m, 60000);
    pn_message_set_creation_time(m, 1000);
    pn_message_set_expiry_time(m, 61000);
    pn_message_set_delivery_count(m, dead ? 10 : 0);

    pn_data_t *a = pn_message_annotations(m);
    pn_data_put_map(a);
    pn_data_enter(a);
    put_sym(a, "x-opt-enqueued-time");
    pn_data_put_timestamp(a, 1000 + seq);
    put_sym(a, "x-opt-sequence-number");
    pn_data_put_long(a, seq);
    put_sym(a, "x-opt-partition-key");
    put_str(a, session);
    if ((b->flags & FLAG_SECOND_SCHEDULED) && !dead) {
        // A message keeps its time after it became active.
        put_sym(a, "x-opt-scheduled-enqueue-time");
        pn_data_put_timestamp(a, 1900000000000);
        put_sym(a, "x-opt-message-state");
        pn_data_put_int(a, seq == 2 ? 2 : 0);
    } else if ((b->flags & FLAG_THIRD_DEFERRED) && !dead) {
        put_sym(a, "x-opt-message-state");
        pn_data_put_int(a, seq == DEFERRED_SEQ ? 1 : 0);
    }
    pn_data_exit(a);

    pn_data_t *p = pn_message_properties(m);
    pn_data_put_map(p);
    pn_data_enter(p);
    put_str(p, "tenant");
    put_str(p, "acme");
    put_str(p, "isVip");
    pn_data_put_bool(p, true);
    put_str(p, "retries");
    pn_data_put_uint(p, 7);
    if (b->flags & FLAG_ODD_PROPS) {
        put_str(p, "nothing");
        pn_data_put_null(p);
        put_str(p, "nan");
        pn_data_put_double(p, NAN);
        put_str(p, "whole");
        pn_data_put_double(p, 5.0);
        put_str(p, "huge");
        pn_data_put_ulong(p, UINT64_MAX);
    }
    if (dead) {
        put_str(p, "DeadLetterReason");
        put_str(p, "Boom");
        put_str(p, "DeadLetterErrorDescription");
        if (b->flags & FLAG_LONG_DESCRIPTION) {
            char text[1201] = "";
            for (size_t i = 0; i < 1200; i += 2) memcpy(text + i, "\xc3\xa9", 3);
            put_str(p, text);
        } else {
            put_str(p, "It broke");
        }
    }
    pn_data_exit(p);
    put_body(b, m, seq);
    return m;
}

static void put_status(const broker *b, pn_message_t *m, const char *key, const char *alternate_key, int status) {
    bool alternate = b->flags & FLAG_ALTERNATE_STATUS;
    pn_data_t *p = pn_message_properties(m);
    pn_data_put_map(p);
    pn_data_enter(p);
    put_str(p, alternate ? alternate_key : key);
    if (alternate) pn_data_put_long(p, status);
    else pn_data_put_int(p, status);
    pn_data_exit(p);
}

static char *encode(pn_message_t *m, size_t *n) {
    for (size_t cap = 4096;; cap *= 2) {
        char *buf = malloc(cap);
        *n = cap;
        int rc = pn_message_encode(m, buf, n);
        if (rc == 0) return buf;
        free(buf);
        if (rc != PN_OVERFLOW) return NULL;
    }
}

static void send_message(conn_state *c, pn_link_t *link, pn_message_t *m, void *context) {
    char tag[24];
    size_t n;
    char *buf = encode(m, &n);
    if (buf) {
        snprintf(tag, sizeof tag, "s%llu", (unsigned long long)++c->next_tag);
        pn_delivery_t *d = pn_delivery(link, pn_dtag(tag, strlen(tag)));
        pn_delivery_set_context(d, context);
        pn_link_send(link, buf, n);
        pn_link_advance(link);
        free(buf);
    }
    pn_message_free(m);
}

// Returns NULL until the message has arrived completely.
static pn_message_t *read_message(conn_state *c, pn_delivery_t *d) {
    size_t n = pn_delivery_pending(d);
    c->arriving = realloc(c->arriving, c->arriving_len + n + 1);
    if (n > 0) pn_link_recv(pn_delivery_link(d), c->arriving + c->arriving_len, n);
    c->arriving_len += n;
    if (pn_delivery_partial(d)) return NULL;
    pn_message_t *m = pn_message();
    pn_message_decode(m, c->arriving, c->arriving_len);
    c->arriving_len = 0;
    return m;
}

static void append(char *out, size_t cap, const char *fmt, ...) {
    size_t len = strlen(out);
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(out + len, cap - len, fmt, ap);
    va_end(ap);
}

static void append_map(char *out, size_t cap, const char *prefix, pn_data_t *d) {
    pn_data_rewind(d);
    if (!pn_data_next(d) || pn_data_type(d) != PN_MAP) return;
    pn_data_enter(d);
    while (pn_data_next(d)) {
        pn_bytes_t k = pn_data_get_atom(d).u.as_bytes;
        char key[128];
        snprintf(key, sizeof key, "%.*s", (int)k.size, k.start);
        if (!pn_data_next(d)) break;
        pn_atom_t v = pn_data_get_atom(d);
        switch (v.type) {
            case PN_STRING:
                append(out, cap, "%s:%s=string:%.*s\n", prefix, key, (int)v.u.as_bytes.size, v.u.as_bytes.start);
                break;
            case PN_BOOL: append(out, cap, "%s:%s=bool:%d\n", prefix, key, v.u.as_bool); break;
            case PN_TIMESTAMP: append(out, cap, "%s:%s=timestamp:%lld\n", prefix, key, (long long)v.u.as_timestamp); break;
            case PN_UINT: append(out, cap, "%s:%s=uint:%u\n", prefix, key, v.u.as_uint); break;
            case PN_LONG: append(out, cap, "%s:%s=long:%lld\n", prefix, key, (long long)v.u.as_long); break;
            case PN_DOUBLE: append(out, cap, "%s:%s=double:%g\n", prefix, key, v.u.as_double); break;
            default: append(out, cap, "%s:%s=%s\n", prefix, key, pn_type_name(v.type)); break;
        }
    }
    pn_data_exit(d);
}

static const char *or_empty(const char *s) { return s ? s : ""; }

static void append_id(char *out, size_t cap, const char *name, pn_atom_t id) {
    if (id.type == PN_STRING) {
        append(out, cap, "%s=%.*s\n", name, (int)id.u.as_bytes.size, id.u.as_bytes.start);
    } else {
        append(out, cap, "%s=\n", name);
    }
}

static void record_copy(broker *b, const char *target, pn_message_t *m) {
    char *o = b->copied;
    size_t cap = sizeof b->copied;
    o[0] = '\0';
    append(o, cap, "target=%s\n", target);
    append_id(o, cap, "id", pn_message_get_id(m));
    append_id(o, cap, "correlation", pn_message_get_correlation_id(m));
    append(o, cap, "session=%s\n", or_empty(pn_message_get_group_id(m)));
    append(o, cap, "subject=%s\n", or_empty(pn_message_get_subject(m)));
    append(o, cap, "reply_to=%s\n", or_empty(pn_message_get_reply_to(m)));
    append(o, cap, "to=%s\n", or_empty(pn_message_get_address(m)));
    append(o, cap, "content_type=%s\n", or_empty(pn_message_get_content_type(m)));
    append(o, cap, "ttl=%u\n", pn_message_get_ttl(m));
    append(o, cap, "expiry=%lld\n", (long long)pn_message_get_expiry_time(m));
    append(o, cap, "delivery_count=%u\n", pn_message_get_delivery_count(m));
    append_map(o, cap, "annotation", pn_message_annotations(m));
    append_map(o, cap, "property", pn_message_properties(m));
    pn_data_t *body = pn_message_body(m);
    pn_data_rewind(body);
    if (pn_data_next(body) && pn_data_type(body) == PN_BINARY) {
        pn_bytes_t v = pn_data_get_binary(body);
        bool ascii = true;
        for (size_t i = 0; i < v.size; i++) ascii = ascii && v.start[i] > 0;
        if (ascii) {
            append(o, cap, "body=%.*s\n", (int)v.size, v.start);
        } else {
            append(o, cap, "body_hex=");
            for (size_t i = 0; i < v.size; i++) append(o, cap, "%02x", (unsigned)(unsigned char)v.start[i]);
            append(o, cap, "\n");
        }
    } else {
        pn_data_rewind(body);
        if (pn_data_next(body)) append(o, cap, "body_type=%s\n", pn_type_name(pn_data_type(body)));
    }
    b->copies++;
}

// The number in an ID that this broker gave, or 0.
static unsigned original_seq(const char *id) {
    unsigned seq = 0;
    int end = 0;
    return sscanf(id, "msg-%u%n", &seq, &end) == 1 && id[end] == '\0' ? seq : 0;
}

static void copy_id(pn_message_t *m, char *out, size_t cap) {
    pn_atom_t id = pn_message_get_id(m);
    out[0] = '\0';
    if (id.type == PN_STRING) snprintf(out, cap, "%.*s", (int)id.u.as_bytes.size, id.u.as_bytes.start);
}

static bool is_third(pn_message_t *m) {
    char id[256];
    copy_id(m, id, sizeof id);
    return original_seq(id) == 3;
}

static bool loses_connection(pn_message_t *m) {
    char id[256];
    copy_id(m, id, sizeof id);
    return strcmp(id, "lose-connection") == 0;
}

// "busy" refuses two tries of the third message as too busy, and "always-busy" every one.
static bool is_busy(broker *b, const char *target) {
    if (b->copies != 2) return false;
    return strcmp(target, "always-busy") == 0 || (strcmp(target, "busy") == 0 && b->busy_sends++ < 2);
}

static void note_order(broker *b, pn_message_t *m) {
    char id[256];
    copy_id(m, id, sizeof id);
    unsigned seq = original_seq(id);
    if (seq < b->last_copy_seq) b->out_of_order++;
    b->last_copy_seq = seq;
}

static bool is_duplicate(broker *b, pn_message_t *m) {
    if (pn_message_get_id(m).type != PN_STRING) return false;
    char text[256];
    copy_id(m, text, sizeof text);
    unsigned seq = original_seq(text);
    if (seq >= 1 && seq <= b->dlq_count) return true;
    for (uint32_t i = 0; i < b->seen_count && i < MAX_SEEN; i++) {
        if (strncmp(text, b->seen[i], sizeof b->seen[i] - 1) == 0) return true;
    }
    snprintf(b->seen[b->seen_count++ % MAX_SEEN], sizeof b->seen[0], "%s", text);
    return false;
}

static void percent_decode(char *s) {
    char *w = s;
    for (char *r = s; *r; r++) {
        unsigned v;
        if (r[0] == '%' && r[1] && r[2] && sscanf(r + 1, "%2x", &v) == 1) {
            *w++ = (char)v;
            r += 2;
        } else {
            *w++ = *r;
        }
    }
    *w = '\0';
}

// Authorises the audience only when the token was signed for that audience or a parent of it.
// An Entra token names no audience: any "eyJ….end" that arrived whole and is declared a jwt will do.
static bool accept_token(conn_state *c, pn_message_t *m) {
    char name[256] = "", type[64] = "", token[1024] = "", resource[512] = "";
    pn_data_t *p = pn_message_properties(m);
    pn_data_rewind(p);
    if (pn_data_next(p) && pn_data_type(p) == PN_MAP) {
        pn_data_enter(p);
        while (pn_data_next(p)) {
            pn_bytes_t k = pn_data_get_string(p);
            if (!pn_data_next(p)) break;
            if (k.size == 4 && strncmp(k.start, "name", 4) == 0) {
                pn_bytes_t v = pn_data_get_string(p);
                snprintf(name, sizeof name, "%.*s", (int)v.size, v.start);
            } else if (k.size == 4 && strncmp(k.start, "type", 4) == 0) {
                pn_bytes_t v = pn_data_get_string(p);
                snprintf(type, sizeof type, "%.*s", (int)v.size, v.start);
            }
        }
        pn_data_exit(p);
    }
    pn_data_t *body = pn_message_body(m);
    pn_data_rewind(body);
    bool whole_jwt = false;
    if (pn_data_next(body)) {
        pn_bytes_t v = pn_data_get_string(body);
        snprintf(token, sizeof token, "%.*s", (int)v.size, v.start);
        whole_jwt = v.size > 7 && memcmp(v.start, "eyJ", 3) == 0 && memcmp(v.start + v.size - 4, ".end", 4) == 0;
    }
    if (strcmp(type, "jwt") == 0) {
        if (!whole_jwt) return false;
    } else {
        const char *sr = strstr(token, "sr=");
        if (!sr || strcmp(type, "servicebus.windows.net:sastoken") != 0) return false;
        snprintf(resource, sizeof resource, "%.*s", (int)strcspn(sr + 3, "&"), sr + 3);
        percent_decode(resource);
        size_t n = strlen(resource);
        if (strncmp(name, resource, n) != 0 || (name[n] != '\0' && name[n] != '/')) return false;
    }

    const char *path = strstr(name, "://");
    path = path ? strchr(path + 3, '/') : NULL;
    if (!path || c->audience_count == MAX_AUDIENCES) return false;
    snprintf(c->audiences[c->audience_count++], sizeof c->audiences[0], "%s", path + 1);
    return true;
}

static bool authorised(conn_state *c, const char *address) {
    if (!(c->b->flags & FLAG_REQUIRE_TOKENS)) return true;
    for (int i = 0; i < c->audience_count; i++) {
        size_t n = strlen(c->audiences[i]);
        if (strncmp(address, c->audiences[i], n) == 0 && (address[n] == '\0' || address[n] == '/')) return true;
    }
    return false;
}

static void refuse_link(pn_link_t *l, const char *name, const char *description) {
    pn_condition_t *cond = pn_link_condition(l);
    pn_condition_set_name(cond, name);
    pn_condition_set_description(cond, description);
    // AMQP answers a refused link without the terminus it asked for.
    pn_terminus_set_type(pn_link_is_sender(l) ? pn_link_source(l) : pn_link_target(l), PN_UNSPECIFIED);
    pn_link_open(l);
    pn_link_close(l);
}

static void add_sender(conn_state *c, pn_link_t *l) {
    int at = 0;
    // A link that the client closed makes room, as every management request has links of its own.
    while (at < c->sender_count && !(pn_link_state(c->senders[at].link) & PN_REMOTE_CLOSED)) at++;
    if (at == MAX_SENDERS) return;
    if (at == c->sender_count) c->sender_count++;
    client_sender s = {.link = l, .credit_at_ms = mono_ms() + c->b->credit_delay_ms, .credited = false};
    c->senders[at] = s;
}

// Service Bus refuses a second link of the same name, even one in the other direction.
static bool name_taken(pn_link_t *l) {
    pn_connection_t *conn = pn_session_connection(pn_link_session(l));
    for (pn_link_t *o = pn_link_head(conn, PN_REMOTE_ACTIVE); o; o = pn_link_next(o, PN_REMOTE_ACTIVE)) {
        if (o != l && strcmp(pn_link_name(o), pn_link_name(l)) == 0) return true;
    }
    return false;
}

// Moves `d` to the value of the session filter and returns whether there is one.
static bool at_session_filter(pn_data_t *d) {
    pn_data_rewind(d);
    if (!pn_data_next(d) || pn_data_type(d) != PN_MAP) return false;
    pn_data_enter(d);
    while (pn_data_next(d)) {
        pn_bytes_t key = pn_data_type(d) == PN_SYMBOL ? pn_data_get_symbol(d) : pn_data_get_string(d);
        if (!pn_data_next(d)) return false;
        if (key.size == strlen(SESSION_FILTER) && memcmp(key.start, SESSION_FILTER, key.size) == 0) return true;
    }
    return false;
}

static bool has_messages(const broker *b, int session) {
    for (uint32_t seq = 1; seq <= b->active_count; seq++) {
        if ((int)((seq - 1) % SESSIONS) != session || b->active[seq] != MSG_AVAILABLE) continue;
        if (!(b->flags & FLAG_THIRD_DEFERRED) || seq != DEFERRED_SEQ) return true;
    }
    return false;
}

// Gives back what the link holds, as the real service does when a session link closes.
static void leave_session(conn_state *c) {
    if (!c->session) return;
    for (uint32_t seq = 1; seq <= c->b->active_count; seq++) {
        if ((int)((seq - 1) % SESSIONS) == c->session - 1 && c->b->active[seq] == MSG_LOCKED) c->b->active[seq] = MSG_AVAILABLE;
    }
    c->b->held[c->session - 1] = false;
    c->session = 0;
    c->queue_out = NULL;
}

// Returns false when the link was refused. Another receiver holds session s2 of the queue "in-use".
static bool take_session(conn_state *c, pn_link_t *l, const char *address) {
    broker *b = c->b;
    if (strcmp(address, "in-use") == 0) b->held[2] = true;
    pn_data_t *wanted = pn_terminus_filter(pn_link_remote_source(l));
    if (!at_session_filter(wanted)) {
        refuse_link(l, "amqp:not-allowed", "It is not possible for an entity that requires sessions to create a non-sessionful message receiver.");
        return false;
    }
    int session = -1;
    if (pn_data_type(wanted) == PN_STRING) {
        char id[16];
        pn_bytes_t s = pn_data_get_string(wanted);
        snprintf(id, sizeof id, "%.*s", (int)s.size, s.start);
        session = id[0] == 's' ? atoi(id + 1) % SESSIONS : 0;
        if (b->held[session]) {
            refuse_link(l, "com.microsoft:session-cannot-be-locked", "The requested session cannot be accepted. It may be locked by another receiver.");
            return false;
        }
    } else {
        for (int i = 0; i < SESSIONS && session < 0; i++) if (!b->held[i] && has_messages(b, i)) session = i;
        if (session < 0) {
            refuse_link(l, "com.microsoft:timeout", "The operation did not complete within the allotted timeout.");
            return false;
        }
    }
    char id[16];
    snprintf(id, sizeof id, "s%d", session);
    pn_data_t *given = pn_terminus_filter(pn_link_source(l));
    pn_data_clear(given);
    pn_data_put_map(given);
    pn_data_enter(given);
    put_sym(given, SESSION_FILTER);
    put_str(given, id);
    pn_data_exit(given);
    b->held[session] = true;
    c->session = session + 1;
    return true;
}

static void on_link_open(conn_state *c, pn_link_t *l) {
    pn_terminus_copy(pn_link_source(l), pn_link_remote_source(l));
    pn_terminus_copy(pn_link_target(l), pn_link_remote_target(l));
    bool broker_sends = pn_link_is_sender(l);
    const char *address = or_empty(pn_terminus_get_address(
        broker_sends ? pn_link_remote_source(l) : pn_link_remote_target(l)));

    if (name_taken(l)) {
        refuse_link(l, "amqp:illegal-state", "operation: R:ATTACH, state: Opened");
        return;
    }
    if (strcmp(address, "$cbs") == 0) {
        pn_link_t **slot = broker_sends ? &c->cbs_out : &c->cbs_in;
        if (*slot) {
            refuse_link(l, "amqp:not-allowed", "A link to connection '1' $cbs node has already been opened.");
            return;
        }
        *slot = l;
        pn_link_open(l);
        if (!broker_sends) add_sender(c, l);
        return;
    }
    if (!authorised(c, address)) {
        refuse_link(l, "amqp:unauthorized-access", "no token for entity");
        return;
    }
    if (strstr(address, "/$management")) {
        pn_link_open(l);
        if (broker_sends) c->mgmt_out = l;
        else add_sender(c, l);
        return;
    }
    bool dead = strstr(address, "/$DeadLetterQueue") != NULL;
    if (broker_sends && (c->b->flags & FLAG_SESSIONS) && !dead && !take_session(c, l, address)) return;
    if (broker_sends && !(c->b->flags & FLAG_SESSIONS) && at_session_filter(pn_terminus_filter(pn_link_remote_source(l)))) {
        if (strcmp(address, "lost-session") == 0) refuse_link(l, "amqp:internal-error", "The service was unable to process the request.");
        else refuse_link(l, "amqp:not-allowed", "A sessionful message receiver cannot be created on an entity that does not require sessions.");
        return;
    }
    if (broker_sends) {
        pn_link_set_rcv_settle_mode(l, pn_link_remote_rcv_settle_mode(l));
        pn_link_open(l);
        c->queue_out = l;
        c->from_dlq = dead;
        return;
    }
    if (strstr(address, "/Subscriptions/")) {
        refuse_link(l, "amqp:not-allowed", "cannot send to a subscription");
        return;
    }
    if (strcmp(address, "small") == 0) pn_link_set_max_message_size(l, 1000);
    pn_link_open(l);
    add_sender(c, l);
}

static int64_t request_field(pn_message_t *req, const char *name) {
    pn_data_t *d = pn_message_body(req);
    int64_t value = 0;
    pn_data_rewind(d);
    if (!pn_data_next(d) || pn_data_type(d) != PN_MAP) return 0;
    pn_data_enter(d);
    while (pn_data_next(d)) {
        pn_bytes_t k = pn_data_get_string(d);
        if (!pn_data_next(d)) break;
        if (k.size == strlen(name) && memcmp(k.start, name, k.size) == 0) {
            value = pn_data_type(d) == PN_LONG ? pn_data_get_long(d) : pn_data_get_int(d);
        }
    }
    pn_data_exit(d);
    return value;
}

// Like the real service, answers with messages at or after the requested sequence number.
static pn_message_t *answer_peek(const broker *b, const char *address, pn_message_t *req) {
    bool dead = strstr(address, "/$DeadLetterQueue/") != NULL;
    uint32_t available = dead ? b->dlq_count : b->active_count;
    int64_t from = request_field(req, "from-sequence-number");
    int64_t limit = request_field(req, "message-count");
    if ((b->flags & FLAG_SHORT_PEEKS) && limit > SHORT_PEEK) limit = SHORT_PEEK;
    int64_t found = 0;

    pn_message_t *reply = pn_message();
    pn_data_t *body = pn_message_body(reply);
    pn_data_put_map(body);
    pn_data_enter(body);
    put_str(body, "messages");
    pn_data_put_list(body);
    pn_data_enter(body);
    for (uint32_t seq = 1; seq <= available && found < limit; seq++) {
        if (seq < from || (dead ? b->dlq : b->active)[seq] == MSG_REMOVED) continue;
        pn_message_t *m = make_message(b, seq, dead);
        size_t n;
        char *raw = encode(m, &n);
        pn_data_put_map(body);
        pn_data_enter(body);
        put_str(body, "message");
        pn_data_put_binary(body, pn_bytes(n, raw));
        pn_data_exit(body);
        free(raw);
        pn_message_free(m);
        found++;
    }
    pn_data_exit(body);
    pn_data_exit(body);

    put_status(b, reply, "statusCode", "status-code", found > 0 ? 200 : 204);
    return reply;
}

static bool bytes_are(pn_bytes_t b, const char *s) { return b.size == strlen(s) && memcmp(b.start, s, b.size) == 0; }

// Moves `d` into the value of `key` in the map that it is at.
static bool enter_value(pn_data_t *d, const char *key) {
    if (pn_data_type(d) != PN_MAP) return false;
    pn_data_enter(d);
    while (pn_data_next(d)) {
        bool found = pn_data_type(d) == PN_STRING && bytes_are(pn_data_get_string(d), key);
        if (!pn_data_next(d)) return false;
        if (found) return true;
    }
    return false;
}

static bool is_operation(pn_message_t *req, const char *name) {
    pn_data_t *p = pn_message_properties(req);
    pn_data_rewind(p);
    return pn_data_next(p) && enter_value(p, "operation") && pn_data_type(p) == PN_STRING && bytes_are(pn_data_get_string(p), name);
}

static pn_message_t *refusal_as(int status, const char *condition, const char *why) {
    pn_message_t *m = pn_message();
    pn_data_t *p = pn_message_properties(m);
    pn_data_put_map(p);
    pn_data_enter(p);
    put_str(p, "statusCode");
    pn_data_put_int(p, status);
    put_str(p, "statusDescription");
    put_str(p, why);
    if (condition) {
        put_str(p, "errorCondition");
        put_sym(p, condition);
    }
    pn_data_exit(p);
    return m;
}

static pn_message_t *refusal(int status, const char *why) { return refusal_as(status, NULL, why); }

static pn_message_t *answer_schedule(broker *b, const char *address, pn_message_t *req) {
    if (b->flags & FLAG_REJECT_SENDS) return refusal(403, "The queue is full.");
    pn_data_t *d = pn_message_body(req);
    pn_data_rewind(d);
    if (!pn_data_next(d) || !enter_value(d, "messages") || pn_data_type(d) != PN_LIST) return refusal(400, "no messages");
    pn_data_enter(d);
    if (!pn_data_next(d) || pn_data_type(d) != PN_MAP) return refusal(400, "no message");
    char envelope[512] = "";
    pn_message_t *m = NULL;
    pn_data_enter(d);
    while (pn_data_next(d)) {
        pn_bytes_t k = pn_data_get_string(d);
        if (!pn_data_next(d)) break;
        if (bytes_are(k, "message") && pn_data_type(d) == PN_BINARY) {
            pn_bytes_t raw = pn_data_get_binary(d);
            m = pn_message();
            pn_message_decode(m, raw.start, raw.size);
        } else {
            pn_bytes_t v = pn_data_get_string(d);
            append(envelope, sizeof envelope, "envelope:%.*s=%.*s\n", (int)k.size, k.start, (int)v.size, v.start);
        }
    }
    if (!m || b->scheduled_count == MAX_SCHEDULED) {
        pn_message_free(m);
        return refusal(400, "cannot schedule this");
    }
    record_copy(b, address, m);
    append(b->copied, sizeof b->copied, "%s", envelope);
    pn_message_free(m);

    pn_message_t *reply = pn_message();
    pn_data_t *body = pn_message_body(reply);
    pn_data_put_map(body);
    pn_data_enter(body);
    put_str(body, "sequence-numbers");
    pn_data_put_array(body, false, PN_LONG);
    pn_data_enter(body);
    pn_data_put_long(body, FIRST_SCHEDULED_SEQ + b->scheduled_count++);
    pn_data_exit(body);
    pn_data_exit(body);
    put_status(b, reply, "statusCode", "status-code", 200);
    return reply;
}

// Like the real service, accepts only an array of longs, and cancels all of them or none. After a
// refusal, the messages that were scheduled still are, but can no longer be cancelled.
static pn_message_t *answer_cancel(broker *b, pn_message_t *req) {
    if (b->flags & FLAG_BUSY_CANCELS) return refusal(503, "the server is busy");
    pn_data_t *d = pn_message_body(req);
    pn_data_rewind(d);
    if (!pn_data_next(d) || !enter_value(d, "sequence-numbers") || pn_data_type(d) != PN_ARRAY || pn_data_get_array_type(d) != PN_LONG) {
        return refusal(400, "sequence-numbers must be an array of long");
    }
    int64_t wanted[MAX_SCHEDULED];
    size_t count = 0;
    pn_data_enter(d);
    while (pn_data_next(d) && count < MAX_SCHEDULED) {
        int64_t at = pn_data_get_long(d) - FIRST_SCHEDULED_SEQ;
        if (at < 0 || at >= b->scheduled_count || b->cancelled[at] || b->stuck[at]) {
            for (size_t i = 0; i < count; i++) b->stuck[wanted[i]] = true;
            if (at + FIRST_SCHEDULED_SEQ == TWICE_CANCELLED_SEQ) return refusal_as(400, "amqp:not-allowed", "The scheduled message with SequenceNumber = 777 is already being cancelled. TrackingId:1, Timestamp:2");
            // The real service does not answer 404.
            return refusal_as(500, "com.microsoft:message-not-found", "Messages not found. TrackingId:1, Timestamp:2");
        }
        wanted[count++] = at;
    }
    for (size_t i = 0; i < count; i++) b->cancelled[wanted[i]] = true;
    pn_message_t *reply = pn_message();
    put_status(b, reply, "statusCode", "status-code", 200);
    return reply;
}

// Only answers for "receive and delete", which removes the message.
static pn_message_t *answer_deferred(conn_state *c, pn_message_t *req) {
    broker *b = c->b;
    pn_data_t *d = pn_message_body(req);
    pn_data_rewind(d);
    if (!pn_data_next(d) || !enter_value(d, "receiver-settle-mode") || pn_data_type(d) != PN_UINT || pn_data_get_uint(d) != 0) return refusal(400, "receiver-settle-mode");
    pn_data_rewind(d);
    if (!pn_data_next(d) || !enter_value(d, "sequence-numbers") || pn_data_type(d) != PN_ARRAY || pn_data_get_array_type(d) != PN_LONG) return refusal(400, "sequence-numbers");
    pn_data_enter(d);
    pn_data_next(d);
    int64_t seq = pn_data_get_long(d);
    if ((b->flags & FLAG_SESSIONS) && c->session - 1 != (int)((seq - 1) % SESSIONS)) return refusal(400, "a deferred message of a session needs the session");
    if (!(b->flags & FLAG_THIRD_DEFERRED) || seq != DEFERRED_SEQ || b->active[seq] != MSG_AVAILABLE) {
        return refusal_as(500, "com.microsoft:message-not-found", "Messages not found. TrackingId:1, Timestamp:2");
    }
    // Like the real service: within a session it depends on the link that holds the session.
    if (!c->session || pn_link_remote_snd_settle_mode(c->queue_out) == PN_SND_SETTLED) b->active[seq] = MSG_REMOVED;
    pn_message_t *reply = pn_message();
    put_status(b, reply, "statusCode", "status-code", 200);
    return reply;
}

static pn_message_t *answer_state(conn_state *c, pn_message_t *req) {
    if (!c->session) return refusal(501, "Invalid command");
    bool *stateless = &c->b->stateless[c->session - 1];
    if (is_operation(req, "com.microsoft:set-session-state")) *stateless = true;
    pn_message_t *reply = pn_message();
    pn_data_t *body = pn_message_body(reply);
    pn_data_put_map(body);
    pn_data_enter(body);
    put_str(body, "session-state");
    if (c->session == 2 && !*stateless) pn_data_put_binary(body, pn_bytes(7, "halfway"));
    else pn_data_put_null(body);
    pn_data_exit(body);
    put_status(c->b, reply, "statusCode", "status-code", 200);
    return reply;
}

static void on_client_message(conn_state *c, pn_delivery_t *d, pn_link_t *l) {
    if (!pn_delivery_readable(d)) return;
    pn_message_t *m = read_message(c, d);
    if (!m) return;
    const char *target = or_empty(pn_terminus_get_address(pn_link_remote_target(l)));
    uint64_t outcome = PN_ACCEPTED;
    bool busy = false;
    if (strcmp(target, "$cbs") == 0) {
        c->cbs_replies_due += accept_token(c, m) ? 1 : 0;
    } else if (strstr(target, "/$management") && !is_operation(m, "com.microsoft:peek-message")) {
        if (c->mgmt_reply) pn_message_free(c->mgmt_reply);
        c->mgmt_reply = NULL;
        if (is_operation(m, "com.microsoft:cancel-scheduled-message")) c->mgmt_reply = answer_cancel(c->b, m);
        else if (is_operation(m, "com.microsoft:receive-by-sequence-number")) c->mgmt_reply = answer_deferred(c, m);
        else if (is_operation(m, "com.microsoft:get-session-state")) c->mgmt_reply = answer_state(c, m);
        else if (is_operation(m, "com.microsoft:set-session-state")) c->mgmt_reply = c->b->flags & FLAG_IGNORE_SENDS ? NULL : answer_state(c, m);
        else if (!is_operation(m, "com.microsoft:schedule-message")) c->mgmt_reply = refusal(501, "unknown operation");
        else if (!(c->b->flags & FLAG_IGNORE_SENDS)) c->mgmt_reply = answer_schedule(c->b, target, m);
    } else if (strstr(target, "/$management")) {
        if (c->mgmt_reply) pn_message_free(c->mgmt_reply);
        c->b->peeks++;
        if (c->b->busy_answers < c->b->flags >> BUSY_PEEKS_SHIFT) {
            c->b->busy_answers++;
            c->mgmt_reply = pn_message();
            put_status(c->b, c->mgmt_reply, "statusCode", "status-code", 503);
        } else {
            c->b->busy_answers = 0;
            c->mgmt_reply = c->b->flags & FLAG_FORWARDS ? refusal(400, "Cannot create a message receiver on an entity with auto-forwarding enabled. TrackingId:1, Timestamp:2") : answer_peek(c->b, target, m);
        }
    } else if (loses_connection(m)) {
        // The client sees the socket close with no verdict on this message.
        c->client_closed = true;
        pn_message_free(m);
        return;
    } else if (c->b->flags & FLAG_IGNORE_SENDS) {
        pn_message_free(m);
        pn_link_advance(l);
        return;
    } else if ((c->b->flags & FLAG_REJECT_SENDS) || ((c->b->flags & FLAG_REJECT_THIRD) && is_third(m))) {
        outcome = PN_REJECTED;
    } else if (is_busy(c->b, target)) {
        outcome = PN_REJECTED;
        busy = true;
    } else if ((c->b->flags & FLAG_DETECT_DUPLICATES) && is_duplicate(c->b, m)) {
        c->b->discarded++;
    } else {
        note_order(c->b, m);
        record_copy(c->b, target, m);
    }
    pn_message_free(m);
    pn_link_advance(l);
    pn_link_flow(l, 1);
    if (outcome == PN_REJECTED) {
        pn_condition_t *why = pn_disposition_condition(pn_delivery_local(d));
        pn_condition_set_name(why, busy ? "com.microsoft:server-busy" : "amqp:resource-limit-exceeded");
        pn_condition_set_description(why, busy ? "The request was terminated because the entity is being throttled." : "The queue is full.");
    }
    pn_delivery_update(d, outcome);
    pn_delivery_settle(d);
}

static msg_state *states(conn_state *c) { return c->from_dlq ? c->b->dlq : c->b->active; }

static void on_outcome(conn_state *c, pn_delivery_t *d) {
    if (!pn_delivery_updated(d)) return;
    uint32_t seq = (uint32_t)(uintptr_t)pn_delivery_get_context(d);
    uint64_t outcome = pn_delivery_remote_state(d);
    if (outcome == PN_ACCEPTED) {
        if (c->b->flags & FLAG_IGNORE_COMPLETION) return;
        states(c)[seq] = MSG_REMOVED;
    } else if (outcome == PN_RELEASED && (c->b->flags & (FLAG_SLOW_RELEASES | FLAG_TRICKLED_RELEASES))) {
        pn_delivery_clear(d);
        if (c->releases_due < MAX_DLQ) {
            c->release_deliveries[c->releases_due] = d;
            c->releases[c->releases_due++] = seq;
        }
        return;
    } else if (outcome == PN_RELEASED) {
        states(c)[seq] = MSG_AVAILABLE;
    } else {
        return;
    }
    pn_delivery_update(d, outcome);
    pn_delivery_settle(d);
}

static void handle_event(conn_state *c, pn_event_t *ev) {
    switch (pn_event_type(ev)) {
        case PN_CONNECTION_REMOTE_OPEN: pn_connection_open(pn_event_connection(ev)); break;
        case PN_CONNECTION_REMOTE_CLOSE: c->client_closed = true; break;
        case PN_SESSION_REMOTE_OPEN: pn_session_open(pn_event_session(ev)); break;
        case PN_LINK_REMOTE_OPEN: on_link_open(c, pn_event_link(ev)); break;
        case PN_LINK_REMOTE_CLOSE:
            if (c->session && pn_event_link(ev) == c->queue_out) {
                leave_session(c);
                pn_link_close(pn_event_link(ev));
            }
            break;
        case PN_DELIVERY:
            if (pn_event_link(ev) == c->queue_out) on_outcome(c, pn_event_delivery(ev));
            else if (pn_link_is_receiver(pn_event_link(ev))) on_client_message(c, pn_event_delivery(ev), pn_event_link(ev));
            break;
        default: break;
    }
}

static void hand_out(conn_state *c) {
    uint32_t count = c->from_dlq ? c->b->dlq_count : c->b->active_count;
    for (uint32_t seq = 1; c->queue_out && seq <= count && pn_link_credit(c->queue_out) > 0; seq++) {
        if (mono_ms() < c->b->paused_until_ms) return;
        if (states(c)[seq] != MSG_AVAILABLE) continue;
        if (!c->from_dlq && seq == 2 && (c->b->flags & FLAG_SECOND_SCHEDULED)) continue;
        if (!c->from_dlq && seq == DEFERRED_SEQ && (c->b->flags & FLAG_THIRD_DEFERRED)) continue;
        if (c->session && (int)((seq - 1) % SESSIONS) != c->session - 1) continue;
        states(c)[seq] = MSG_LOCKED;
        if (c->from_dlq) c->b->dlq_sent++;
        if ((c->b->flags & FLAG_PAUSING) && c->b->dlq_sent % PAUSE_AFTER == 0) c->b->paused_until_ms = mono_ms() + PAUSE_MS;
        send_message(c, c->queue_out, make_message(c->b, seq, c->from_dlq), (void *)(uintptr_t)seq);
    }
}

static void produce(conn_state *c) {
    for (int i = 0; i < c->sender_count; i++) {
        if (!c->senders[i].credited && mono_ms() >= c->senders[i].credit_at_ms) {
            pn_link_flow(c->senders[i].link, 10);
            c->senders[i].credited = true;
        }
    }
    while (c->cbs_out && c->cbs_replies_due > 0 && pn_link_credit(c->cbs_out) > 0) {
        pn_message_t *m = pn_message();
        put_status(c->b, m, "status-code", "statusCode", 202);
        send_message(c, c->cbs_out, m, NULL);
        c->cbs_replies_due--;
    }
    if (c->mgmt_reply && c->mgmt_out && pn_link_credit(c->mgmt_out) > 0) {
        send_message(c, c->mgmt_out, c->mgmt_reply, NULL);
        c->mgmt_reply = NULL;
    }
    hand_out(c);
    // Released messages go out again on the next turn if the client still has credit.
    bool held = (c->b->flags & FLAG_TRICKLED_RELEASES) && mono_ms() < c->trickle_at_ms;
    if (!held) c->trickle_at_ms = mono_ms() + TRICKLE_MS;
    for (int i = 0; !held && i < RELEASES_PER_TURN && c->releases_done < c->releases_due; i++, c->releases_done++) {
        states(c)[c->releases[c->releases_done]] = MSG_AVAILABLE;
        pn_delivery_update(c->release_deliveries[c->releases_done], PN_RELEASED);
        pn_delivery_settle(c->release_deliveries[c->releases_done]);
    }
    if (c->queue_out && pn_link_get_drain(c->queue_out) &&
        (!(c->b->flags & FLAG_SLOW_RELEASES) || ++c->drain_turns > DRAIN_TURNS)) {
        pn_link_drained(c->queue_out);
    }
}

static bool stopping(broker *b) {
    pthread_mutex_lock(&b->mu);
    bool s = b->stopping;
    pthread_mutex_unlock(&b->mu);
    return s;
}

static void serve(broker *b, int fd) {
    fcntl(fd, F_SETFL, O_NONBLOCK);
#ifdef SO_NOSIGPIPE
    int one = 1;
    setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &one, sizeof one);
#endif
    conn_state c;
    memset(&c, 0, sizeof c);
    c.b = b;
    pn_connection_driver_init(&c.driver, NULL, NULL);
    pn_transport_set_server(c.driver.transport);
    pn_sasl_allowed_mechs(pn_sasl(c.driver.transport), "ANONYMOUS");
    pn_transport_require_auth(c.driver.transport, false);
    if (b->flags & FLAG_IDLE_LIMIT) pn_transport_set_idle_timeout(c.driver.transport, IDLE_LIMIT_MS);

    bool open = true;
    while (open && !stopping(b)) {
        pn_rwbytes_t r = pn_connection_driver_read_buffer(&c.driver);
        if (r.size > 0) {
            ssize_t n = recv(fd, r.start, r.size, 0);
            if (n > 0) pn_connection_driver_read_done(&c.driver, (size_t)n);
            else if (n == 0 || (errno != EAGAIN && errno != EWOULDBLOCK)) open = false;
        }
        if (b->flags & FLAG_IDLE_LIMIT) pn_transport_tick(c.driver.transport, mono_ms());
        pthread_mutex_lock(&b->mu);
        pn_event_t *ev;
        while ((ev = pn_connection_driver_next_event(&c.driver)) != NULL) handle_event(&c, ev);
        if (c.client_closed) {
            open = false;
            // With credit left, more messages were already on their way to the client.
            if (b->flags & FLAG_SLOW_RELEASES) hand_out(&c);
        }
        if (open) produce(&c);
        pthread_mutex_unlock(&b->mu);

        pn_bytes_t w = pn_connection_driver_write_buffer(&c.driver);
        if ((b->flags & FLAG_STALLING) && !c.stalled_until_ms && c.written > STALL_AFTER) c.stalled_until_ms = mono_ms() + STALL_MS;
        if (open && w.size > 0 && mono_ms() >= c.stalled_until_ms) {
            ssize_t n = send(fd, w.start, w.size, 0);
            if (n > 0) pn_connection_driver_write_done(&c.driver, (size_t)n);
            if (n > 0) c.written += (size_t)n;
        }
        struct pollfd p = {.fd = fd, .events = POLLIN, .revents = 0};
        if (open) poll(&p, 1, 2);
    }
    if (c.mgmt_reply) pn_message_free(c.mgmt_reply);
    free(c.arriving);
    pn_connection_driver_destroy(&c.driver);
    close(fd);
    pthread_mutex_lock(&b->mu);
    leave_session(&c);
    b->finished_connections++;
    b->serving = false;
    pthread_mutex_unlock(&b->mu);
}

static void *run(void *arg) {
    broker *b = arg;
    while (!stopping(b)) {
        struct pollfd p = {.fd = b->listen_fd, .events = POLLIN, .revents = 0};
        if (poll(&p, 1, 10) <= 0) continue;
        int fd = accept(b->listen_fd, NULL, NULL);
        if (fd < 0) continue;
        pthread_mutex_lock(&b->mu);
        b->serving = true;
        pthread_mutex_unlock(&b->mu);
        serve(b, fd);
    }
    return NULL;
}

uint64_t sb_mock_start(uint32_t dlq_messages, uint32_t active_messages, uint32_t body_size,
                       uint32_t credit_delay_ms, uint32_t flags, uint16_t *out_port) {
    if (dlq_messages > MAX_DLQ || active_messages > MAX_DLQ) return 0;
    broker *b = calloc(1, sizeof *b);
    if (!b) return 0;
    b->dlq_count = dlq_messages;
    b->active_count = active_messages;
    b->body_size = body_size;
    b->credit_delay_ms = credit_delay_ms;
    b->flags = flags;
    pthread_mutex_init(&b->mu, NULL);

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof addr);
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    socklen_t len = sizeof addr;
    b->listen_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (b->listen_fd < 0 || bind(b->listen_fd, (struct sockaddr *)&addr, sizeof addr) != 0 ||
        listen(b->listen_fd, 4) != 0 || getsockname(b->listen_fd, (struct sockaddr *)&addr, &len) != 0 ||
        pthread_create(&b->thread, NULL, run, b) != 0) {
        if (b->listen_fd >= 0) close(b->listen_fd);
        free(b);
        return 0;
    }
    *out_port = ntohs(addr.sin_port);
    return (uint64_t)(uintptr_t)b;
}

int32_t sb_mock_wait_idle(uint64_t handle) {
    broker *b = (broker *)(uintptr_t)handle;
    for (int64_t end = mono_ms() + 3000; mono_ms() < end; usleep(2000)) {
        pthread_mutex_lock(&b->mu);
        bool idle = b->finished_connections > 0 && !b->serving;
        pthread_mutex_unlock(&b->mu);
        if (idle) return 0;
    }
    return -1;
}

uint32_t sb_mock_stat(uint64_t handle, int32_t which) {
    broker *b = (broker *)(uintptr_t)handle;
    uint32_t remaining = 0, locked = 0;
    pthread_mutex_lock(&b->mu);
    for (uint32_t i = 1; i <= b->dlq_count; i++) {
        remaining += b->dlq[i] != MSG_REMOVED;
        locked += b->dlq[i] == MSG_LOCKED;
    }
    uint32_t waiting = 0, waiting_locked = 0;
    for (uint32_t i = 1; i <= b->active_count; i++) {
        waiting += b->active[i] != MSG_REMOVED;
        waiting_locked += b->active[i] == MSG_LOCKED;
    }
    uint32_t copies = b->copies;
    uint32_t connections = b->finished_connections;
    uint32_t discarded = b->discarded;
    uint32_t dlq_sent = b->dlq_sent;
    uint32_t peeks = b->peeks;
    uint32_t out_of_order = b->out_of_order;
    uint32_t scheduled = 0;
    for (uint32_t i = 0; i < b->scheduled_count; i++) scheduled += !b->cancelled[i];
    pthread_mutex_unlock(&b->mu);
    if (which == STAT_SCHEDULED) return scheduled;
    if (which == STAT_WAITING_LOCKED) return waiting_locked;
    if (which == STAT_WAITING) return waiting;
    if (which == STAT_OUT_OF_ORDER) return out_of_order;
    if (which == STAT_CONNECTIONS) return connections;
    return which == STAT_REMAINING ? remaining : which == STAT_LOCKED ? locked : which == STAT_DISCARDED ? discarded : which == STAT_DLQ_SENT ? dlq_sent : which == STAT_PEEKS ? peeks : copies;
}

int32_t sb_mock_copied_message(uint64_t handle, uint8_t *out, size_t cap, uint32_t *out_len) {
    broker *b = (broker *)(uintptr_t)handle;
    pthread_mutex_lock(&b->mu);
    size_t n = strlen(b->copied);
    if (n > cap) n = cap;
    memcpy(out, b->copied, n);
    pthread_mutex_unlock(&b->mu);
    *out_len = (uint32_t)n;
    return 0;
}

void sb_mock_stop(uint64_t handle) {
    broker *b = (broker *)(uintptr_t)handle;
    pthread_mutex_lock(&b->mu);
    b->stopping = true;
    pthread_mutex_unlock(&b->mu);
    pthread_join(b->thread, NULL);
    close(b->listen_fd);
    pthread_mutex_destroy(&b->mu);
    free(b);
}
