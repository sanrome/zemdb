#!/usr/bin/env python3
"""Paso S2 of Fase 4.5 (never merged): prepares the Safari of a macOS runner for the driver.

    python3 safari_setup.py tcc       # Apple events from the job to Safari
    python3 safari_setup.py popups    # pop-ups allowed for 127.0.0.1, checked with a page
    python3 safari_setup.py profile   # a profile of Safari, "S2", by its settings, as a person

- tcc: the job drives Safari with AppleScript, and macOS asks a person whether
  hosted-compute-agent (the responsible process of the job) may control Safari. The rows below,
  in the TCC database of the user, are what that dialog stores once a person clicks Allow.
- popups: Settings > Websites > Pop-up Windows, 127.0.0.1: Allow, which Safari keeps in
  ~/Library/Safari/PerSitePreferences.db (PerSitePreferencesPopUpWindow = 2). Only for the
  domain; if a page still cannot open one, also for every site (the default), and says so.
- profile: Settings > Profiles, a new profile named S2, with UI scripting through System Events,
  and then File > New Window > New S2 Window: a window with a storage of its own, since the
  private window of Safari has no OPFS. It prints the UI it went through.
"""
import base64
import json
import os
import subprocess
import sys
import tempfile
import threading
import time
import http.server

HERE = os.path.dirname(os.path.abspath(__file__))
USER_TCC = os.path.expanduser('~/Library/Application Support/com.apple.TCC/TCC.db')
PER_SITE = os.path.expanduser('~/Library/Safari/PerSitePreferences.db')
PORT = 9802


def sh(cmd, timeout=60, quiet=False):
    try:
        r = subprocess.run(cmd, shell=isinstance(cmd, str), capture_output=True, text=True, timeout=timeout)
        out = (r.stdout + ('\n' + r.stderr if r.stderr.strip() else '')).strip()
        if not quiet:
            print(f'$ {cmd if isinstance(cmd, str) else " ".join(cmd)[:300]}  -> rc={r.returncode}\n{out[:8000]}', flush=True)
        return r.returncode, r.stdout.strip()
    except subprocess.TimeoutExpired:
        print(f'$ {cmd}  -> TIMEOUT after {timeout}s', flush=True)
        return None, ''


def osa(script, timeout=30):
    return sh(['osascript', '-e', script], timeout=timeout)


def tcc():
    req = os.path.join(tempfile.gettempdir(), 'safari.csreq')
    sh(f"echo 'identifier \"com.apple.Safari\" and anchor apple' | csreq -r- -b {req}")
    blob = open(req, 'rb').read().hex()
    for client in ['/opt/hca/hosted-compute-agent', '/usr/bin/osascript', '/bin/bash']:
        sql = ("INSERT OR REPLACE INTO access (service, client, client_type, auth_value, auth_reason, auth_version, csreq, "
               "policy_id, indirect_object_identifier_type, indirect_object_identifier, indirect_object_code_identity, flags, "
               "last_modified, pid, pid_version, boot_uuid, last_reminded) VALUES ('kTCCServiceAppleEvents', "
               f"'{client}', 1, 2, 3, 1, NULL, NULL, 0, 'com.apple.Safari', X'{blob}', NULL, "
               "CAST(strftime('%s','now') AS INTEGER), NULL, NULL, 'UNUSED', CAST(strftime('%s','now') AS INTEGER))")
        sh(['sudo', 'sqlite3', USER_TCC, sql], quiet=True)
    sh(['sudo', 'sqlite3', USER_TCC, "select client, auth_value, indirect_object_identifier from access "
        "where service = 'kTCCServiceAppleEvents' and indirect_object_identifier = 'com.apple.Safari'"])
    sh('sudo pkill -x tccd; sleep 1; pgrep -lx tccd')
    rc, out = osa('tell application "Safari" to return id of every window', timeout=60)
    print('APPLE EVENTS TO SAFARI:', 'allowed' if rc == 0 else 'NOT allowed', flush=True)
    quit_safari()


def quit_safari():
    osa('tell application "Safari" to close every window', timeout=20)
    osa('quit app "Safari"', timeout=20)
    for _ in range(40):
        if subprocess.run(['pgrep', '-x', 'Safari'], capture_output=True).returncode != 0:
            break
        time.sleep(0.25)
    sh('pkill -x Safari; true', quiet=True)
    time.sleep(1)


EVENTS = []


class Handler(http.server.SimpleHTTPRequestHandler):
    def __init__(self, *a, **k):
        super().__init__(*a, directory=os.path.join(HERE, 'probe', 'www'), **k)

    def log_message(self, *a):
        pass

    def do_POST(self):
        body = self.rfile.read(int(self.headers.get('Content-Length') or 0))
        try:
            EVENTS.append(json.loads(body))
        except ValueError:
            pass
        self.send_response(204)
        self.end_headers()


def popup_check(label):
    EVENTS.clear()
    sh(['open', '-a', 'Safari', f'http://127.0.0.1:{PORT}/popup.html?try={label}'])
    deadline = time.time() + 30
    while time.time() < deadline:
        opens = [e for e in EVENTS if e.get('kind') == 'open']
        if len(opens) == 3:
            break
        time.sleep(0.5)
    opens = [e for e in EVENTS if e.get('kind') == 'open']
    print(f'pop-ups ({label}):', [(e['how'], e['ok']) for e in opens], flush=True)
    quit_safari()
    return len(opens) == 3 and all(e['ok'] for e in opens)


def popups():
    srv = http.server.ThreadingHTTPServer(('127.0.0.1', PORT), Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    quit_safari()
    sh(['sqlite3', PER_SITE, "INSERT OR REPLACE INTO preference_values (domain, preference, preference_value) "
        "VALUES ('127.0.0.1', 'PerSitePreferencesPopUpWindow', 2);"])
    if popup_check('domain'):
        print('POP-UPS: allowed for the domain 127.0.0.1 (PerSitePreferencesPopUpWindow = 2)', flush=True)
    else:
        sh(['sqlite3', PER_SITE, "INSERT OR REPLACE INTO default_preferences (preference, default_value) "
            "VALUES ('PerSitePreferencesPopUpWindow', 2);"])
        ok = popup_check('default')
        print(f'POP-UPS: {"allowed" if ok else "NOT allowed"} with the domain and the default for every site', flush=True)
    sh(['sqlite3', PER_SITE, 'select * from preference_values; select * from default_preferences;'])
    srv.shutdown()


# AppleScript: clicks the first element of the role `role` named `name` in any window of Safari
# (its sheets included), or sets its value, and says which it was.
FIND = """tell application "System Events" to tell process "Safari"
  repeat with w in windows
    repeat with e in (entire contents of w)
      try
        if role of e is "%s" and (%s) then
          %s
          return "found: " & (name of e as text)
        end if
      end try
    end repeat
  end repeat
  return "none"
end tell"""


def click(name, role='AXButton'):
    return osa(FIND % (role, f'name of e is "{name}"', 'click e'), timeout=60)[1]


def file_menu():
    tell = 'tell application "System Events" to tell process "Safari"'
    rc, top = osa(tell + ' to return name of every menu item of menu "File" of menu bar 1')
    rc2, sub = osa(tell + ' to return name of every menu item of menu 1 of menu item "New Window" of menu "File" of menu bar 1')
    return top + ' | ' + (sub if rc2 == 0 else '')


def profile():
    tell = 'tell application "System Events" to tell process "Safari"'
    sh(['open', '-a', 'Safari'])
    time.sleep(6)
    print('FILE MENU before:', file_menu(), flush=True)
    osa('tell application "Safari" to activate\ndelay 0.5\n' + tell + ' to keystroke "," using command down')
    time.sleep(2)
    osa(tell + ' to click button "Profiles" of toolbar 1 of front window')
    time.sleep(1.5)
    # Settings > Profiles > Start Using Profiles: a sheet with the name of the second profile.
    print('start:', click('Start Using Profiles'), flush=True)
    time.sleep(2)
    osa(tell + ' to return {name, role} of every UI element of every sheet of every window', timeout=60)
    rc, out = osa(tell + ' to return entire contents of sheet 1 of front window', timeout=60)
    # The name: the first text field, typed as a person would.
    print('name field:', osa(FIND % ('AXTextField', 'true', 'set focused of e to true'), timeout=60)[1], flush=True)
    osa(tell + ' to keystroke "a" using command down')
    osa(tell + ' to keystroke "S2"')
    time.sleep(0.5)
    for name in ['Create Profile', 'Create', 'Done', 'OK']:
        res = click(name)
        print(f'{name}:', res, flush=True)
        if res.startswith('found'):
            break
    time.sleep(2)
    osa(tell + ' to return name of every window')
    osa(tell + ' to keystroke "w" using command down')
    time.sleep(1)
    menu = file_menu()
    ok = 'New S2 Window' in menu
    print('PROFILE WINDOW:', 'available' if ok else 'NOT available', menu, flush=True)
    if ok and os.environ.get('S2_PROFILE_FLAG'):
        open(os.environ['S2_PROFILE_FLAG'], 'w').write('S2\n')
    if not ok:
        shot('profile')
    quit_safari()


def movecheck():
    """The OPFS of Safari with a sync access handle open on a file: move and remove it by another
    handle of the same file, by the same handle, and a second sync access handle (probe/www/move.html)."""
    srv = http.server.ThreadingHTTPServer(('127.0.0.1', PORT), Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    EVENTS.clear()
    sh(['open', '-a', 'Safari', f'http://127.0.0.1:{PORT}/move.html'])
    deadline = time.time() + 40
    while time.time() < deadline and not any(e.get('kind') == 'mvdone' for e in EVENTS):
        time.sleep(0.5)
    for e in EVENTS:
        if e.get('kind') in ('mv', 'mvdone', 'load'):
            print('MOVE', json.dumps({k: v for k, v in e.items() if k not in ('tab', 'load', 'seq', 't')}), flush=True)
    quit_safari()
    srv.shutdown()


def shot(label):
    # Only when the profile could not be made: what the screen showed, as base64 in the log.
    path = os.path.join(tempfile.gettempdir(), f'shot-{label}.png')
    sh(['screencapture', '-x', path])
    if os.path.exists(path):
        sh(['sips', '-Z', '1000', path], quiet=True)
        print(f'SCREENSHOT {label} (the profile of Safari could not be made) BEGIN', flush=True)
        print(base64.b64encode(open(path, 'rb').read()).decode(), flush=True)
        print(f'SCREENSHOT {label} END', flush=True)


if __name__ == '__main__':
    {'tcc': tcc, 'popups': popups, 'profile': profile, 'movecheck': movecheck}[sys.argv[1]]()
