#ifndef SB_AMQP_H
#define SB_AMQP_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

// Returns 0 on success, non-zero on failure. Writes NUL-terminated info/error into out_buf.
int32_t sb_amqp_probe(uint8_t *out_buf, size_t out_cap, uint32_t *out_len);

#define SB_AMQP_BUFFER_TOO_SMALL (-2)
// Returned by sb_amqp_peek when the service kept refusing because of too many requests.
#define SB_AMQP_BUSY (-3)

// Writes a JSON array of messages into out_buf. When it does not fit, returns
// SB_AMQP_BUFFER_TOO_SMALL and sets *out_len to its length. *kept then holds the array until
// sb_amqp_take_kept is called.
int32_t sb_amqp_peek(
    const char *host,
    uint16_t port,
    int32_t use_tls,
    const char *sas_token,
    const char *entity_path,
    int32_t is_dlq,
    uint64_t from_seq,
    uint32_t max_count,
    uint32_t timeout_ms,
    uint8_t *out_buf,
    size_t out_cap,
    uint32_t *out_len,
    uint64_t *kept
);

// Copies the first out_cap bytes of what sb_amqp_peek kept, then frees it. out_cap may be 0, and
// must not be more than the length that sb_amqp_peek gave.
void sb_amqp_take_kept(uint64_t kept, uint8_t *out_buf, size_t out_cap);

// `props` here and below are custom properties: for each a letter for its type (T text, I whole
// number, F decimal, B true or false), then its name and its value, each ending in a zero byte.
int32_t sb_amqp_send(
    const char *host,
    uint16_t port,
    int32_t use_tls,
    const char *sas_token,
    const char *entity_path,
    const char *message_id,
    const char *correlation_id,
    const char *session_id,
    const char *content_type,
    const char *subject,
    const char *props,
    size_t props_len,
    const char *body,
    size_t body_len,
    uint32_t timeout_ms,
    uint8_t *err_buf,
    size_t err_cap,
    uint32_t *err_len
);

// Returned when the service answered and refused. Nothing was changed.
#define SB_AMQP_REFUSED (-4)

// Has the service deliver a message at `due_ms`, in milliseconds since 1970. *seq becomes its
// sequence number.
int32_t sb_amqp_schedule(
    const char *host,
    uint16_t port,
    int32_t use_tls,
    const char *sas_token,
    const char *entity_path,
    const char *message_id,
    const char *correlation_id,
    const char *session_id,
    const char *content_type,
    const char *subject,
    const char *props,
    size_t props_len,
    const char *body,
    size_t body_len,
    uint64_t due_ms,
    uint32_t timeout_ms,
    uint64_t *seq,
    uint8_t *err_buf,
    size_t err_cap,
    uint32_t *err_len
);

// What sb_amqp_cancel_scheduled reports for each message.
enum {
    SB_CANCEL_NOT_TRIED = 0,
    SB_CANCEL_DONE = 1,
    SB_CANCEL_REFUSED = 2,
    SB_CANCEL_UNCERTAIN = 3,
};

// Cancels the scheduled messages `seqs`, one after another. Returns 0 when each was tried; err_buf
// then says why the first refused one was refused. Otherwise err_buf says why it stopped.
int32_t sb_amqp_cancel_scheduled(
    const char *host,
    uint16_t port,
    int32_t use_tls,
    const char *sas_token,
    const char *entity_path,
    const uint64_t *seqs,
    size_t count,
    uint32_t timeout_ms,
    uint8_t *results,
    size_t results_cap,
    uint8_t *err_buf,
    size_t err_cap,
    uint32_t *err_len
);

// Sends a changed copy of active message `seq`; the original stays in the queue. Empty fields
// keep their original values, and `props` leaves properties with other names alone. In a change,
// `props` can also hold X and a name, which removes that property, and S, which removes the subject.
int32_t sb_amqp_resend(
    const char *host,
    uint16_t port,
    int32_t use_tls,
    const char *sas_token,
    const char *entity_path,
    const char *target_path,
    const char *target_sas_token,  // empty when sas_token already covers target_path
    uint64_t seq,
    const char *message_id,
    const char *correlation_id,
    const char *session_id,
    const char *content_type,
    const char *subject,
    const char *props,
    size_t props_len,
    const char *body,
    size_t body_len,
    int32_t keep_body,
    uint32_t timeout_ms,
    uint8_t *err_buf,
    size_t err_cap,
    uint32_t *err_len
);

int32_t sb_amqp_replay_dlq(
    const char *host,
    uint16_t port,
    int32_t use_tls,
    const char *sas_token,
    const char *entity_path,
    const char *target_path,
    const char *target_sas_token,  // empty when sas_token already covers target_path
    uint64_t target_seq,
    int32_t has_override,
    const char *override_message_id,
    const char *override_correlation_id,
    const char *override_session_id,
    const char *override_content_type,
    const char *override_subject,
    const char *override_props,
    size_t override_props_len,
    const char *override_body,
    size_t override_body_len,
    int32_t override_keep_body,
    uint32_t timeout_ms,
    uint8_t *err_buf,
    size_t err_cap,
    uint32_t *err_len
);

// What sb_amqp_replay_many reports for each message.
enum {
    SB_REPLAY_NOT_TRIED = 0,
    SB_REPLAY_DONE = 1,
    SB_REPLAY_REFUSED = 2,    // not delivered; the original stays
    SB_REPLAY_UNCERTAIN = 3,  // the copy may have arrived although the original is still there
};

// Replays the dead letters `seqs` one after another. `new_ids` holds one line for each: the message
// ID of its copy, or nothing to keep the original's. `props` is what to change about the properties
// of every copy, as for sb_amqp_replay_dlq. `bodies` holds the changed bodies one after another, and
// `body_lens` the length of each message's part, or UINT64_MAX to keep its body. Returns 0 when every message was tried;
// err_buf then says why the first refused one was refused. Otherwise err_buf says why it stopped.
int32_t sb_amqp_replay_many(
    const char *host,
    uint16_t port,
    int32_t use_tls,
    const char *sas_token,
    const char *entity_path,
    const char *target_path,
    const char *target_sas_token,
    const uint64_t *seqs,
    size_t count,
    const char *new_ids,
    const char *props,
    size_t props_len,
    const char *bodies,
    size_t bodies_len,
    const uint64_t *body_lens,
    size_t body_lens_len,
    uint32_t timeout_ms,
    uint8_t *results,
    size_t results_cap,
    uint8_t *err_buf,
    size_t err_cap,
    uint32_t *err_len
);

// Permanently deletes the messages with these sequence numbers and leaves the others. Each entry of
// `results` tells what became of a message, as for sb_amqp_replay_many.
int32_t sb_amqp_delete_many(
    const char *host, uint16_t port, int32_t use_tls, const char *sas_token, const char *entity_path, int32_t dead_letters,
    const uint64_t *seqs, size_t count, uint32_t timeout_ms, uint8_t *results, size_t results_cap,
    uint8_t *err_buf, size_t err_cap, uint32_t *err_len
);

// Reads the state of a session, or removes it when `clear` is not 0. This holds the session for a
// moment, and fails when a receiver holds it. *found tells whether there is a state.
int32_t sb_amqp_session_state(
    const char *host, uint16_t port, int32_t use_tls, const char *sas_token, const char *entity_path, const char *session_id,
    int32_t clear, uint32_t timeout_ms, uint8_t *out_buf, size_t out_cap, uint32_t *out_len, int32_t *found,
    uint8_t *err_buf, size_t err_cap, uint32_t *err_len
);

// Permanently deletes up to `max_count` messages from `entity_path`, or from its dead-letter queue.
// *removed counts the deletions the broker confirmed, also on failure. Fewer than `max_count` with
// return value 0 means that nothing more was available, unless *more is 1: then it ended because of
// the time that many sessions take, and can be called again.
int32_t sb_amqp_purge(
    const char *host,
    uint16_t port,
    int32_t use_tls,
    const char *sas_token,
    const char *entity_path,
    int32_t dead_letters,
    uint32_t max_count,
    uint32_t timeout_ms,
    uint32_t *removed,
    uint32_t *more,
    uint8_t *err_buf,
    size_t err_cap,
    uint32_t *err_len
);

// Moves up to `max_count` messages from `entity_path`, or from its dead-letter queue, to
// `target_path`, oldest first and in order. Each original is removed once its copy has arrived.
// Stops at a message that the target refuses. `id_prefix` starts the message IDs of the copies, or is
// empty to keep the originals'. *moved counts the confirmed moves, also on failure. *uncertain counts
// the copies that may have arrived although their originals are still there. Fewer than `max_count`
// with return value 0 means that nothing more was available, unless *more is 1, as above.
int32_t sb_amqp_move(
    const char *host,
    uint16_t port,
    int32_t use_tls,
    const char *sas_token,
    const char *entity_path,
    int32_t dead_letters,
    const char *target_path,
    const char *target_sas_token,
    uint32_t max_count,
    const char *id_prefix,
    int32_t keep_reason,
    uint32_t timeout_ms,
    uint32_t *moved,
    uint32_t *uncertain,
    uint32_t *more,
    uint8_t *err_buf,
    size_t err_cap,
    uint32_t *err_len
);

// What happened to each message that was to be sent.
enum {
    SB_SEND_NOT_TRIED = 0,
    SB_SEND_DONE = 1,
    SB_SEND_REFUSED = 2,    // not delivered; the others are still sent
    SB_SEND_UNCERTAIN = 3,  // it may or may not have arrived
};

// Sends `count` messages to `entity_path` in order over one link, each confirmed before the next.
// `messages` holds seven fields for each, one after another: message ID, correlation ID, session ID,
// content type, subject, properties (as `props` above) and body. A field is its length in four
// bytes, lowest first, then that many bytes, then a zero byte which the length does not count.
// Returns 0 when every message was tried; err_buf then says why the first refused one was refused.
// Otherwise err_buf says why it stopped.
int32_t sb_amqp_send_many(
    const char *host, uint16_t port, int32_t use_tls, const char *sas_token, const char *entity_path,
    const uint8_t *messages, size_t messages_len, size_t count, uint32_t timeout_ms,
    uint8_t *results, size_t results_cap, uint8_t *err_buf, size_t err_cap, uint32_t *err_len
);

// What sb_amqp_copy_to reports, besides the values above, for a message that is not in the source any
// more or still waits for its time.
enum { SB_COPY_GONE = 4 };

// Sends a copy of each of the messages `seqs` of `entity_path` to `target_path` of another
// namespace, in this order, over one connection to each. The source is only peeked. `id_prefix`
// starts the message IDs of the copies, or is empty to keep the originals'. Returns 0 when each was
// tried; err_buf then says why the first refused one was refused. Otherwise err_buf says why it
// stopped.
int32_t sb_amqp_copy_to(
    const char *host, uint16_t port, int32_t use_tls, const char *sas_token, const char *entity_path, int32_t dead_letters,
    const char *target_host, uint16_t target_port, int32_t target_use_tls, const char *target_sas_token, const char *target_path,
    const uint64_t *seqs, size_t count, const char *id_prefix, uint32_t timeout_ms, uint8_t *results, size_t results_cap,
    uint8_t *err_buf, size_t err_cap, uint32_t *err_len
);

#ifdef __cplusplus
}
#endif

#endif
