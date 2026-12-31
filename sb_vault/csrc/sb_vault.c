// Connection strings in the macOS Keychain, one generic password for each.

#include <CoreFoundation/CoreFoundation.h>
#include <Security/Security.h>
#include <stdint.h>
#include <string.h>

static CFStringRef text(const char *s) {
    return CFStringCreateWithCString(NULL, s, kCFStringEncodingUTF8);
}

static bool put_bytes(uint8_t *out, size_t cap, uint32_t *len, const void *bytes, size_t n) {
    if (n > cap || n > UINT32_MAX) return false;
    memcpy(out, bytes, n);
    *len = (uint32_t)n;
    return true;
}

// Writes what went wrong to `out` and returns `status`.
static int32_t report(OSStatus status, uint8_t *out, size_t cap, uint32_t *len) {
    char msg[512] = "";
    CFStringRef why = SecCopyErrorMessageString(status, NULL);
    if (!why || !CFStringGetCString(why, msg, sizeof(msg), kCFStringEncodingUTF8)) {
        strcpy(msg, "the Keychain reported an unknown error");
    }
    if (why) CFRelease(why);
    size_t n = strlen(msg);
    put_bytes(out, cap, len, msg, n < cap ? n : cap);
    return status;
}

// Describes the passwords of `service`, or only the one named `account`. The caller releases it.
// Returns NULL when either name cannot be used, as without it the query would match more passwords.
static CFMutableDictionaryRef query(const char *service, const char *account) {
    CFStringRef s = text(service);
    CFStringRef a = account ? text(account) : NULL;
    CFMutableDictionaryRef q = NULL;
    if (s && (a || !account)) {
        q = CFDictionaryCreateMutable(NULL, 0, &kCFTypeDictionaryKeyCallBacks, &kCFTypeDictionaryValueCallBacks);
    }
    if (q) {
        CFDictionarySetValue(q, kSecClass, kSecClassGenericPassword);
        CFDictionarySetValue(q, kSecAttrService, s);
        if (a) CFDictionarySetValue(q, kSecAttrAccount, a);
    }
    if (s) CFRelease(s);
    if (a) CFRelease(a);
    return q;
}

// Writes the names, each followed by a newline. Reads no secrets, so macOS does not ask the user.
int32_t sb_vault_list(const char *service, uint8_t *out, size_t cap, uint32_t *len) {
    *len = 0;
    CFMutableDictionaryRef q = query(service, NULL);
    if (!q) return report(errSecParam, out, cap, len);
    CFDictionarySetValue(q, kSecMatchLimit, kSecMatchLimitAll);
    CFDictionarySetValue(q, kSecReturnAttributes, kCFBooleanTrue);
    CFTypeRef found = NULL;
    OSStatus status = SecItemCopyMatching(q, &found);
    CFRelease(q);
    if (status == errSecItemNotFound) return 0;
    if (status != errSecSuccess) return report(status, out, cap, len);
    if (!found || CFGetTypeID(found) != CFArrayGetTypeID()) {
        if (found) CFRelease(found);
        return report(errSecInternalError, out, cap, len);
    }

    size_t used = 0;
    for (CFIndex i = 0; i < CFArrayGetCount(found); i++) {
        CFStringRef name = CFDictionaryGetValue(CFArrayGetValueAtIndex(found, i), kSecAttrAccount);
        char line[512];
        if (!name || !CFStringGetCString(name, line, sizeof(line) - 1, kCFStringEncodingUTF8)) continue;
        size_t n = strlen(line);
        line[n++] = '\n';
        if (used + n > cap) break;
        memcpy(out + used, line, n);
        used += n;
    }
    CFRelease(found);
    *len = (uint32_t)used;
    return 0;
}

// Fails when `account` exists already.
int32_t sb_vault_add(const char *service, const char *account, const uint8_t *secret, size_t secret_len, uint8_t *err, size_t cap, uint32_t *len) {
    *len = 0;
    CFMutableDictionaryRef q = query(service, account);
    CFDataRef data = CFDataCreate(NULL, secret, (CFIndex)secret_len);
    if (!q || !data) {
        if (q) CFRelease(q);
        if (data) CFRelease(data);
        return report(errSecParam, err, cap, len);
    }
    CFDictionarySetValue(q, kSecValueData, data);
    OSStatus status = SecItemAdd(q, NULL);
    CFRelease(data);
    CFRelease(q);
    return status == errSecSuccess ? 0 : report(status, err, cap, len);
}

// macOS may ask the user for permission, and this call waits for the answer.
int32_t sb_vault_load(const char *service, const char *account, uint8_t *out, size_t cap, uint32_t *len) {
    *len = 0;
    CFMutableDictionaryRef q = query(service, account);
    if (!q) return report(errSecParam, out, cap, len);
    CFDictionarySetValue(q, kSecReturnData, kCFBooleanTrue);
    CFTypeRef data = NULL;
    OSStatus status = SecItemCopyMatching(q, &data);
    CFRelease(q);
    if (status != errSecSuccess) return report(status, out, cap, len);
    if (!data || CFGetTypeID(data) != CFDataGetTypeID()) {
        if (data) CFRelease(data);
        return report(errSecInternalError, out, cap, len);
    }
    bool fits = put_bytes(out, cap, len, CFDataGetBytePtr(data), (size_t)CFDataGetLength(data));
    CFRelease(data);
    return fits ? 0 : report(errSecBufferTooSmall, out, cap, len);
}

int32_t sb_vault_remove(const char *service, const char *account, uint8_t *err, size_t cap, uint32_t *len) {
    *len = 0;
    CFMutableDictionaryRef q = query(service, account);
    if (!q) return report(errSecParam, err, cap, len);
    OSStatus status = SecItemDelete(q);
    CFRelease(q);
    return status == errSecSuccess ? 0 : report(status, err, cap, len);
}
