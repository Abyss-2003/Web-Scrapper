"""Showing a file or a folder in the computer's file manager, in front of the dashboard.

The dashboard's 📂 buttons ask the pipeline's server, a background program, to open Explorer. Windows lets only the
program in front bring a window forward, so Explorer's new window used to open behind the browser (or only blink in
the taskbar), which looked as if nothing happened. So the window is looked up after Explorer opens it and brought
forward through the foreground window's input queue (AttachThreadInput), the documented way past that rule; if
Windows still refuses, its taskbar button flashes.
"""

import os
from pathlib import Path
import subprocess
import sys
import threading
import time

EXPLORER_CLASS = 'CabinetWClass'   # the window class of File Explorer's folder windows
FIND_SECONDS = 5.0


def reveal(path):
    """Open the file manager on `path`: a file is shown selected in its folder, a folder is opened. Returns False
    when `path` does not exist or no file manager could be started. On Windows the new window is brought to the
    front in a background thread (it can take Explorer a second or two to open it)."""
    path = Path(path)
    if not path.exists():
        return False
    if os.name == 'nt':
        explorer = Path(os.environ.get('SystemRoot') or r'C:\Windows') / 'explorer.exe'
        # One command line string: Explorer reads "/select," and the quoted path itself (a Windows path cannot
        # contain a quote, so nothing can break out of it).
        command = f'"{explorer}" /select,"{path}"' if path.is_file() else f'"{explorer}" "{path}"'
        folder = path.parent if path.is_file() else path
        before = {hwnd for hwnd, _ in explorer_windows()}
        try:
            subprocess.Popen(command)  # noqa: S603 - a fixed program and a local path
        except OSError:
            return False
        threading.Thread(target=bring_to_front, args=(folder.name, before), name='bring-explorer-forward',
                         daemon=True).start()
        return True
    opener = 'open' if sys.platform == 'darwin' else 'xdg-open'
    try:
        subprocess.Popen([opener, '-R', str(path)] if sys.platform == 'darwin' else
                         [opener, str(path if path.is_dir() else path.parent)])
    except OSError:
        return False
    return True


def _user32():
    import ctypes
    from ctypes import wintypes
    user32 = ctypes.WinDLL('user32', use_last_error=True)
    user32.EnumWindows.argtypes = [ctypes.WINFUNCTYPE(wintypes.BOOL, wintypes.HWND, wintypes.LPARAM), wintypes.LPARAM]
    user32.GetClassNameW.argtypes = [wintypes.HWND, wintypes.LPWSTR, ctypes.c_int]
    user32.GetWindowTextW.argtypes = [wintypes.HWND, wintypes.LPWSTR, ctypes.c_int]
    user32.IsWindowVisible.argtypes = [wintypes.HWND]
    user32.IsIconic.argtypes = [wintypes.HWND]
    user32.ShowWindow.argtypes = [wintypes.HWND, ctypes.c_int]
    user32.GetForegroundWindow.restype = wintypes.HWND
    user32.GetWindowThreadProcessId.argtypes = [wintypes.HWND, ctypes.POINTER(wintypes.DWORD)]
    user32.GetWindowThreadProcessId.restype = wintypes.DWORD
    user32.AttachThreadInput.argtypes = [wintypes.DWORD, wintypes.DWORD, wintypes.BOOL]
    user32.BringWindowToTop.argtypes = [wintypes.HWND]
    user32.SetForegroundWindow.argtypes = [wintypes.HWND]
    user32.FlashWindow.argtypes = [wintypes.HWND, wintypes.BOOL]
    return ctypes, wintypes, user32


def explorer_windows():
    """(hwnd, title) of every visible File Explorer window, front-most first. Empty off Windows."""
    if os.name != 'nt':
        return []
    ctypes, wintypes, user32 = _user32()
    found = []

    @ctypes.WINFUNCTYPE(wintypes.BOOL, wintypes.HWND, wintypes.LPARAM)
    def collect(hwnd, _):
        if user32.IsWindowVisible(hwnd):
            name = ctypes.create_unicode_buffer(64)
            user32.GetClassNameW(hwnd, name, 64)
            if name.value == EXPLORER_CLASS:
                title = ctypes.create_unicode_buffer(512)
                user32.GetWindowTextW(hwnd, title, 512)
                found.append((hwnd, title.value))
        return True

    user32.EnumWindows(collect, 0)
    return found


def bring_to_front(folder_name, before=(), seconds=FIND_SECONDS):
    """Find Explorer's window for `folder_name` (a new one first; Explorer may also reuse a window already open on
    that folder) and bring it forward. True when it ended up in front."""
    deadline = time.monotonic() + seconds
    wanted = folder_name.casefold()
    while time.monotonic() < deadline:
        matches = [hwnd for hwnd, title in explorer_windows() if wanted and wanted in title.casefold()]
        fresh = [hwnd for hwnd in matches if hwnd not in before]
        if fresh or (matches and time.monotonic() > deadline - seconds / 2):
            return activate((fresh or matches)[0])
        time.sleep(0.15)
    return False


def activate(hwnd):
    """Bring a window to the front from a background program. True when Windows allowed it; otherwise the window's
    taskbar button flashes so it can still be found."""
    if os.name != 'nt':
        return False
    ctypes, wintypes, user32 = _user32()
    kernel32 = ctypes.WinDLL('kernel32')
    if user32.IsIconic(hwnd):
        user32.ShowWindow(hwnd, 9)   # SW_RESTORE
    foreground = user32.GetForegroundWindow()
    theirs = user32.GetWindowThreadProcessId(foreground, None) if foreground else 0
    own = kernel32.GetCurrentThreadId()
    attached = bool(theirs and theirs != own and user32.AttachThreadInput(own, theirs, True))
    try:
        user32.BringWindowToTop(hwnd)
        user32.SetForegroundWindow(hwnd)
    finally:
        if attached:
            user32.AttachThreadInput(own, theirs, False)
    if user32.GetForegroundWindow() == hwnd:
        return True
    user32.FlashWindow(hwnd, True)
    return False
