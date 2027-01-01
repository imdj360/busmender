// What differs between Windows and the other systems: sockets, the clock, and where certificates are.
#ifndef SB_OS_H
#define SB_OS_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <time.h>

#ifdef _WIN32

#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <winsock2.h>
#include <ws2tcpip.h>
#include <windows.h>
#include <process.h>
#include <string.h>

typedef ptrdiff_t sb_ssize;
#define strdup _strdup
#define SB_SEND_FLAGS 0
#define SB_ERR_REFUSED WSAECONNREFUSED
#define SB_ERR_TIMED_OUT WSAETIMEDOUT

static inline int64_t sb_os_now_ms(void) { return (int64_t)GetTickCount64(); }
static inline long sb_os_process_id(void) { return (long)_getpid(); }
static inline int sb_os_error(void) { return WSAGetLastError(); }
static inline bool sb_os_would_block(int e) { return e == WSAEWOULDBLOCK; }
static inline bool sb_os_connecting(int e) { return e == WSAEWOULDBLOCK || e == WSAEINPROGRESS; }
static inline bool sb_os_interrupted(int e) { return e == WSAEINTR; }
static inline void sb_os_close(int fd) { closesocket((SOCKET)fd); }
static inline int sb_os_poll(struct pollfd *fds, unsigned n, int ms) { return WSAPoll(fds, n, ms); }

static inline bool sb_os_utc(const time_t *at, struct tm *out) { return gmtime_s(out, at) == 0; }

static inline const char *sb_os_error_text(int e) {
    static _Thread_local char text[256];
    DWORD n = FormatMessageA(FORMAT_MESSAGE_FROM_SYSTEM | FORMAT_MESSAGE_IGNORE_INSERTS, NULL, (DWORD)e, 0, text, sizeof(text), NULL);
    while (n > 0 && (text[n - 1] == '\r' || text[n - 1] == '\n' || text[n - 1] == '.')) n--;
    text[n] = '\0';
    if (n == 0) snprintf(text, sizeof(text), "error %d", e);
    return text;
}

// The handle of a socket fits into an int: Windows only uses its lower 32 bits.
static inline int sb_os_socket(const struct addrinfo *ai) {
    SOCKET s = socket(ai->ai_family, ai->ai_socktype, ai->ai_protocol);
    if (s == INVALID_SOCKET) return -1;
    u_long on = 1;
    ioctlsocket(s, FIONBIO, &on);
    return (int)s;
}

static inline void sb_os_start(void) {
    WSADATA data;
    WSAStartup(MAKEWORD(2, 2), &data);
}

// Proton's name for the trusted roots that Windows keeps for the whole computer.
static inline const char *sb_os_trusted_roots(void) { return "lmss:root"; }

// Windows downloads a root the first time that a certificate needs it, which is too late for Proton:
// it has read the list by then.
static inline bool sb_os_adds_roots_when_needed(void) { return true; }

#else

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netdb.h>
#include <poll.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <unistd.h>

typedef ssize_t sb_ssize;
#ifdef MSG_NOSIGNAL
#define SB_SEND_FLAGS MSG_NOSIGNAL
#else
#define SB_SEND_FLAGS 0
#endif
#define SB_ERR_REFUSED ECONNREFUSED
#define SB_ERR_TIMED_OUT ETIMEDOUT

static inline int64_t sb_os_now_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (int64_t)ts.tv_sec * 1000LL + (int64_t)(ts.tv_nsec / 1000000);
}
static inline long sb_os_process_id(void) { return (long)getpid(); }
static inline int sb_os_error(void) { return errno; }
static inline bool sb_os_would_block(int e) { return e == EAGAIN || e == EWOULDBLOCK; }
static inline bool sb_os_connecting(int e) { return e == EINPROGRESS; }
static inline bool sb_os_interrupted(int e) { return e == EINTR; }
static inline void sb_os_close(int fd) { close(fd); }
static inline int sb_os_poll(struct pollfd *fds, unsigned n, int ms) { return poll(fds, (nfds_t)n, ms); }
static inline const char *sb_os_error_text(int e) { return strerror(e); }
static inline bool sb_os_utc(const time_t *at, struct tm *out) { return gmtime_r(at, out) != NULL; }

static inline int sb_os_socket(const struct addrinfo *ai) {
    int s = socket(ai->ai_family, ai->ai_socktype, ai->ai_protocol);
    if (s < 0) return -1;
#ifdef SO_NOSIGPIPE
    int no_sigpipe = 1;
    setsockopt(s, SOL_SOCKET, SO_NOSIGPIPE, &no_sigpipe, sizeof(no_sigpipe));
#endif
    int flags = fcntl(s, F_GETFL, 0);
    if (flags >= 0) fcntl(s, F_SETFL, flags | O_NONBLOCK);
    return s;
}

static inline void sb_os_start(void) {}
static inline bool sb_os_adds_roots_when_needed(void) { return false; }

// The Linux places are those where Blood's HTTPS looks, so that listing and AMQP agree.
static inline const char *sb_os_trusted_roots(void) {
    static const char *const paths[] = {
        "/etc/ssl/cert.pem",
        "/etc/ssl/certs/ca-certificates.crt",
        "/etc/pki/tls/certs/ca-bundle.crt",
        "/etc/ssl/ca-bundle.pem",
        "/etc/pki/tls/cacert.pem",
        "/etc/pki/ca-trust/extracted/pem/tls-ca-bundle.pem",
        "/opt/homebrew/etc/ca-certificates/cert.pem",
    };
    for (size_t i = 0; i < sizeof(paths) / sizeof(paths[0]); i++) {
        if (access(paths[i], R_OK) == 0) return paths[i];
    }
    return NULL;
}

#endif
#endif
