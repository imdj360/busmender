#define WIN32_LEAN_AND_MEAN
#include <windows.h>
#include <commdlg.h>
#include <shlobj.h>
#include <stdint.h>

static const GUID SB_DOWNLOADS = { 0x374DE290, 0x123F, 0x4565, { 0x91, 0x64, 0x39, 0xC4, 0x92, 0x5E, 0x46, 0x7B } };

static int32_t put_path(const wchar_t *path, uint8_t *out, size_t cap, uint32_t *out_len) {
    int n = WideCharToMultiByte(CP_UTF8, 0, path, lstrlenW(path), (char *)out, cap > INT32_MAX ? INT32_MAX : (int)cap, NULL, NULL);
    if (n <= 0) return -1;
    *out_len = (uint32_t)n;
    return 0;
}

/* Writes the path of the user's folder for downloads to `out`. */
int32_t sb_window_downloads(uint8_t *out, size_t cap, uint32_t *out_len) {
    *out_len = 0;
    wchar_t *path = NULL;
    int32_t rc = SHGetKnownFolderPath(&SB_DOWNLOADS, 0, NULL, &path) == S_OK ? put_path(path, out, cap, out_len) : -1;
    CoTaskMemFree(path);
    return rc;
}

/* From win/ui_win.h of Blood's `ui` package, which has no Blood function for it. */
void *blood_win_hwnd_for_host(uint64_t host);
uint32_t blood_win_set_titlebar(void *hwnd, float height_pt, uint32_t flags, const float *client_rects_xywh, uint32_t rect_count);

/* Says how high the title bar is, and where it has buttons: x, y, width and height for each. Main
   thread only. */
int32_t sb_window_title_bar(uint64_t host, float height, const float *buttons, size_t count) {
    return blood_win_set_titlebar(blood_win_hwnd_for_host(host), height, 0, buttons, (uint32_t)(count / 4)) ? 0 : -1;
}

/* Maximises the window, or puts it back. Main thread only. */
void sb_window_title_double_click(void) {
    HWND window = GetActiveWindow();
    if (window) PostMessageW(window, WM_SYSCOMMAND, IsZoomed(window) ? SC_RESTORE : SC_MAXIMIZE, 0);
}

/* Lets the next window be drawn without the graphics card, whose driver may not be able to. Returns
   non-zero when that was so already. Main thread only. */
int32_t sb_window_draw_in_software(void) {
    wchar_t now[8];
    if (GetEnvironmentVariableW(L"BLOOD_UI_FORCE_WARP", now, 8) > 0) return -1;
    return SetEnvironmentVariableW(L"BLOOD_UI_FORCE_WARP", L"1") ? 0 : -1;
}

/* Shows the dialog to open one JSON file and waits for the answer. Returns 0 with the path in `out`,
   or non-zero when none was chosen. Main thread only. */
int32_t sb_window_choose_file(uint8_t *out, size_t cap, uint32_t *out_len) {
    static wchar_t path[32768];
    path[0] = L'\0';
    *out_len = 0;
    OPENFILENAMEW ask = {
        .lStructSize = sizeof(ask),
        .hwndOwner = GetActiveWindow(),
        .lpstrFilter = L"JSON files\0*.json\0All files\0*.*\0",
        .lpstrFile = path,
        .nMaxFile = 32768,
        .Flags = OFN_FILEMUSTEXIST | OFN_PATHMUSTEXIST | OFN_HIDEREADONLY | OFN_NOCHANGEDIR | OFN_EXPLORER,
    };
    if (!GetOpenFileNameW(&ask)) return -1;
    return put_path(path, out, cap, out_len);
}

/* Without a console, this is the only way to say it. */
void sb_window_say_none(void) {
    MessageBoxW(NULL,
        L"BusMender could not open its window, with or without the graphics card. An update of Windows or of the "
        L"graphics driver may help.\n\nPlease report it at github.com/imdj360/busmender/issues. The command line, "
        L"busmender.exe, works without a window.",
        L"BusMender", MB_OK | MB_ICONERROR);
}
