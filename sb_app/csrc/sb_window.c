#include <CoreFoundation/CoreFoundation.h>
#include <objc/message.h>
#include <objc/runtime.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>

void *objc_autoreleasePoolPush(void);
void objc_autoreleasePoolPop(void *pool);

typedef id (*send_get)(id, SEL);
typedef void (*send_act)(id, SEL, id);

/* Does what a double-click on a title bar does, as chosen in System Settings. Main thread only. */
void sb_window_title_double_click(void) {
    id app = ((send_get)objc_msgSend)((id)objc_getClass("NSApplication"), sel_registerName("sharedApplication"));
    id window = app ? ((send_get)objc_msgSend)(app, sel_registerName("mainWindow")) : NULL;
    if (!window) return;
    const char *action = "performZoom:";
    CFPropertyListRef choice = CFPreferencesCopyAppValue(CFSTR("AppleActionOnDoubleClick"), kCFPreferencesCurrentApplication);
    if (choice) {
        if (CFEqual(choice, CFSTR("Minimize"))) action = "performMiniaturize:";
        else if (CFEqual(choice, CFSTR("None"))) action = NULL;
        CFRelease(choice);
    }
    if (action) ((send_act)objc_msgSend)(window, sel_registerName(action), NULL);
}

void sb_window_say_none(void) { fputs("BusMender could not open its window.\n", stderr); }

/* Only Windows needs these three. */
int32_t sb_window_draw_in_software(void) { return -1; }
int32_t sb_window_downloads(uint8_t *out, size_t cap, uint32_t *out_len) {
    (void)out, (void)cap;
    *out_len = 0;
    return -1;
}
int32_t sb_window_title_bar(uint64_t host, float height, const float *buttons, size_t count) {
    (void)host, (void)height, (void)buttons, (void)count;
    return -1;
}

/* Shows the open panel for one JSON file and waits for the answer. Returns 0 with the path in
   `out`, or non-zero when none was chosen. Main thread only. */
int32_t sb_window_choose_file(uint8_t *out, size_t cap, uint32_t *out_len) {
    void *pool = objc_autoreleasePoolPush();
    int32_t rc = -1;
    *out_len = 0;
    id panel = ((send_get)objc_msgSend)((id)objc_getClass("NSOpenPanel"), sel_registerName("openPanel"));
    if (panel) {
        id app = ((send_get)objc_msgSend)((id)objc_getClass("NSApplication"), sel_registerName("sharedApplication"));
        id window = ((send_get)objc_msgSend)(app, sel_registerName("keyWindow"));
        const void *json = CFSTR("json");
        CFArrayRef types = CFArrayCreate(NULL, &json, 1, &kCFTypeArrayCallBacks);
        ((send_act)objc_msgSend)(panel, sel_registerName("setAllowedFileTypes:"), (id)types);
        CFRelease(types);
        long answer = ((long (*)(id, SEL))objc_msgSend)(panel, sel_registerName("runModal"));
        /* macOS does not give the keyboard back to the window by itself. */
        if (window) ((send_act)objc_msgSend)(window, sel_registerName("makeKeyAndOrderFront:"), NULL);
        /* 1 is NSModalResponseOK. */
        if (answer == 1) {
            id url = ((send_get)objc_msgSend)(panel, sel_registerName("URL"));
            const char *path = url ? ((const char *(*)(id, SEL))objc_msgSend)(url, sel_registerName("fileSystemRepresentation")) : NULL;
            size_t n = path ? strlen(path) : 0;
            if (n > 0 && n <= cap) {
                memcpy(out, path, n);
                *out_len = (uint32_t)n;
                rc = 0;
            }
        }
    }
    objc_autoreleasePoolPop(pool);
    return rc;
}
