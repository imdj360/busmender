// Stands in for the Keychain on systems where connections cannot be saved yet.

#include <stddef.h>
#include <stdint.h>
#include <string.h>

static int32_t refuse(uint8_t *out, size_t cap, uint32_t *len) {
    static const char why[] = "saved connections only work on macOS and Windows";
    size_t n = sizeof(why) - 1 < cap ? sizeof(why) - 1 : cap;
    memcpy(out, why, n);
    *len = (uint32_t)n;
    return -50;
}

int32_t sb_vault_list(const char *service, uint8_t *out, size_t cap, uint32_t *len) {
    (void)service, (void)out, (void)cap;
    *len = 0;
    return 0;
}

int32_t sb_vault_add(const char *service, const char *account, const uint8_t *secret, size_t secret_len, uint8_t *err, size_t cap, uint32_t *len) {
    (void)service, (void)account, (void)secret, (void)secret_len;
    return refuse(err, cap, len);
}

int32_t sb_vault_load(const char *service, const char *account, uint8_t *out, size_t cap, uint32_t *len) {
    (void)service, (void)account;
    return refuse(out, cap, len);
}

int32_t sb_vault_remove(const char *service, const char *account, uint8_t *err, size_t cap, uint32_t *len) {
    (void)service, (void)account;
    return refuse(err, cap, len);
}
