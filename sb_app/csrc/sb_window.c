#include <CoreFoundation/CoreFoundation.h>
#include <objc/message.h>
#include <objc/runtime.h>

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
