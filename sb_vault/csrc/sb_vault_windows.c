// Connection strings in the Windows Credential Manager, one generic credential for each, named
// "<service>:<account>". Windows encrypts them for the user who saved them.

#define WIN32_LEAN_AND_MEAN
#include <windows.h>
#include <wincred.h>
#include <stdbool.h>
#include <stdint.h>
#include <string.h>

#define SB_TARGET_CAP 1024
// What the macOS version answers for a name that cannot be used.
#define SB_BAD_NAME (-50)

static bool put_bytes(uint8_t *out, size_t cap, uint32_t *len, const void *bytes, size_t n) {
    if (n > cap || n > UINT32_MAX) return false;
    memcpy(out, bytes, n);
    *len = (uint32_t)n;
    return true;
}

static int32_t explain(int32_t status, const char *why, uint8_t *out, size_t cap, uint32_t *len) {
    size_t n = strlen(why);
    put_bytes(out, cap, len, why, n < cap ? n : cap);
    return status;
}

// Writes what went wrong to `out` and returns `error`.
static int32_t report(DWORD error, uint8_t *out, size_t cap, uint32_t *len) {
    wchar_t wide[256];
    char msg[768];
    DWORD n = FormatMessageW(FORMAT_MESSAGE_FROM_SYSTEM | FORMAT_MESSAGE_IGNORE_INSERTS, NULL, error, 0, wide, 256, NULL);
    while (n > 0 && (wide[n - 1] == L'\r' || wide[n - 1] == L'\n' || wide[n - 1] == L' ')) n--;
    int size = n > 0 ? WideCharToMultiByte(CP_UTF8, 0, wide, (int)n, msg, sizeof(msg) - 1, NULL, NULL) : 0;
    msg[size] = '\0';
    return explain((int32_t)error, size > 0 ? msg : "the Credential Manager reported an unknown error", out, cap, len);
}

// Writes "<service>:<account>" to `out`, which has room for SB_TARGET_CAP characters.
static bool target_name(const char *service, const char *account, wchar_t *out) {
    int n = MultiByteToWideChar(CP_UTF8, MB_ERR_INVALID_CHARS, service, -1, out, SB_TARGET_CAP);
    if (n <= 0 || n >= SB_TARGET_CAP) return false;
    out[n - 1] = L':';
    return MultiByteToWideChar(CP_UTF8, MB_ERR_INVALID_CHARS, account, -1, out + n, SB_TARGET_CAP - n) > 0;
}

static void free_secret(CREDENTIALW *cred) {
    SecureZeroMemory(cred->CredentialBlob, cred->CredentialBlobSize);
    CredFree(cred);
}

// Writes the names, each followed by a newline.
int32_t sb_vault_list(const char *service, uint8_t *out, size_t cap, uint32_t *len) {
    *len = 0;
    wchar_t pattern[SB_TARGET_CAP];
    if (!target_name(service, "*", pattern)) return explain(SB_BAD_NAME, "this name cannot be used", out, cap, len);
    size_t prefix = wcslen(pattern) - 1;
    DWORD count = 0;
    CREDENTIALW **found = NULL;
    if (!CredEnumerateW(pattern, 0, &count, &found)) {
        DWORD error = GetLastError();
        return error == ERROR_NOT_FOUND ? 0 : report(error, out, cap, len);
    }
    size_t used = 0;
    for (DWORD i = 0; i < count; i++) {
        SecureZeroMemory(found[i]->CredentialBlob, found[i]->CredentialBlobSize);
        char line[512];
        if (found[i]->Type != CRED_TYPE_GENERIC || wcslen(found[i]->TargetName) <= prefix) continue;
        int n = WideCharToMultiByte(CP_UTF8, 0, found[i]->TargetName + prefix, -1, line, sizeof(line), NULL, NULL);
        if (n <= 1) continue;
        line[n - 1] = '\n';
        if (used + (size_t)n > cap) continue;
        memcpy(out + used, line, (size_t)n);
        used += (size_t)n;
    }
    CredFree(found);
    *len = (uint32_t)used;
    return 0;
}

// Fails when `account` exists already. Windows would replace it.
int32_t sb_vault_add(const char *service, const char *account, const uint8_t *secret, size_t secret_len, uint8_t *err, size_t cap, uint32_t *len) {
    *len = 0;
    wchar_t target[SB_TARGET_CAP];
    if (!target_name(service, account, target)) return explain(SB_BAD_NAME, "this name cannot be used", err, cap, len);
    if (secret_len > CRED_MAX_CREDENTIAL_BLOB_SIZE) {
        return explain(ERROR_INVALID_PARAMETER, "the connection string is longer than Windows can keep", err, cap, len);
    }
    CREDENTIALW *old = NULL;
    if (CredReadW(target, CRED_TYPE_GENERIC, 0, &old)) {
        free_secret(old);
        return explain(ERROR_ALREADY_EXISTS, "this name is taken; Windows does not tell capitals apart", err, cap, len);
    }
    DWORD error = GetLastError();
    if (error != ERROR_NOT_FOUND) return report(error, err, cap, len);
    CREDENTIALW cred = {
        .Type = CRED_TYPE_GENERIC,
        .TargetName = target,
        .CredentialBlobSize = (DWORD)secret_len,
        .CredentialBlob = (BYTE *)secret,
        .Persist = CRED_PERSIST_LOCAL_MACHINE,
    };
    return CredWriteW(&cred, 0) ? 0 : report(GetLastError(), err, cap, len);
}

int32_t sb_vault_load(const char *service, const char *account, uint8_t *out, size_t cap, uint32_t *len) {
    *len = 0;
    wchar_t target[SB_TARGET_CAP];
    if (!target_name(service, account, target)) return explain(SB_BAD_NAME, "this name cannot be used", out, cap, len);
    CREDENTIALW *cred = NULL;
    if (!CredReadW(target, CRED_TYPE_GENERIC, 0, &cred)) {
        DWORD error = GetLastError();
        if (error == ERROR_NOT_FOUND) return explain((int32_t)error, "there is no saved connection with this name", out, cap, len);
        return report(error, out, cap, len);
    }
    bool fits = put_bytes(out, cap, len, cred->CredentialBlob, cred->CredentialBlobSize);
    free_secret(cred);
    return fits ? 0 : report(ERROR_INSUFFICIENT_BUFFER, out, cap, len);
}

int32_t sb_vault_remove(const char *service, const char *account, uint8_t *err, size_t cap, uint32_t *len) {
    *len = 0;
    wchar_t target[SB_TARGET_CAP];
    if (!target_name(service, account, target)) return explain(SB_BAD_NAME, "this name cannot be used", err, cap, len);
    return CredDeleteW(target, CRED_TYPE_GENERIC, 0) ? 0 : report(GetLastError(), err, cap, len);
}
