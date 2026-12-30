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

// Writes a JSON array of messages into out_buf. When it does not fit, returns
// SB_AMQP_BUFFER_TOO_SMALL and sets *out_len to the capacity needed.
int32_t sb_amqp_peek(
    const char *host,
    uint16_t port,
    int32_t use_tls,
    const char *sas_token,
    const char *sas_key_name,
    const char *sas_key_value,
    const char *entity_path,
    int32_t is_dlq,
    uint64_t from_seq,
    uint32_t max_count,
    uint32_t timeout_ms,
    uint8_t *out_buf,
    size_t out_cap,
    uint32_t *out_len
);

int32_t sb_amqp_send(
    const char *host,
    uint16_t port,
    int32_t use_tls,
    const char *sas_token,
    const char *sas_key_name,
    const char *sas_key_value,
    const char *entity_path,
    const char *message_id,
    const char *correlation_id,
    const char *session_id,
    const char *content_type,
    const char *body,
    size_t body_len,
    const char *props_json,
    uint32_t timeout_ms,
    uint8_t *err_buf,
    size_t err_cap,
    uint32_t *err_len
);

// Sends a changed copy of active message `seq`; the original stays in the queue. Empty fields
// keep their original values.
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
    const char *sas_key_name,
    const char *sas_key_value,
    const char *entity_path,
    const char *target_path,
    const char *target_sas_token,  // empty when sas_token already covers target_path
    uint64_t target_seq,
    int32_t has_override,
    const char *override_message_id,
    const char *override_correlation_id,
    const char *override_session_id,
    const char *override_content_type,
    const char *override_body,
    size_t override_body_len,
    int32_t override_keep_body,
    const char *override_props_json,
    uint32_t timeout_ms,
    uint8_t *err_buf,
    size_t err_cap,
    uint32_t *err_len
);

#ifdef __cplusplus
}
#endif

#endif
