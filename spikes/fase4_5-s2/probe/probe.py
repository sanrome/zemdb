#!/usr/bin/env python3
"""Paso S2 of Fase 4.5, the probe of a runner (never merged): what Safari (macOS) or the Firefox
of the runner (Linux, under Xvfb) let the driver do: AppleScript and System Events, pop-ups, a
private window, the bfcache, nested Workers, the prerender, the OPFS of a private window.

    python3 probe.py safari
    python3 probe.py firefox --binary /usr/lib/firefox/firefox

Everything goes to stdout, for the log of the job.
"""
import base64
import http.server
import json
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import time

HERE = os.path.dirname(os.path.abspath(__file__))
WWW = os.path.join(HERE, 'www')
PORT = 9802
BASE = f'http://127.0.0.1:{PORT}/'
EVENTS = []
CV = threading.Condition()
T0 = time.time()


def log(*a):
    print(f'[{time.time() - T0:7.1f}]', *a, flush=True)


class Handler(http.server.SimpleHTTPRequestHandler):
    extensions_map = {**http.server.SimpleHTTPRequestHandler.extensions_map,
                      '.js': 'text/javascript', '.mjs': 'text/javascript', '.html': 'text/html'}

    def __init__(self, *a, **k):
        super().__init__(*a, directory=WWW, **k)

    def log_message(self, *a):
        pass

    def end_headers(self):
        self.send_header('Cache-Control', 'no-cache')
        super().end_headers()

    def do_POST(self):
        n = int(self.headers.get('Content-Length') or 0)
        body = self.rfile.read(n)
        try:
            ev = json.loads(body)
        except ValueError:
            ev = {'raw': body[:500].decode(errors='replace')}
        ev['rt'] = round(time.time() - T0, 2)
        with CV:
            EVENTS.append(ev)
            CV.notify_all()
        print('EV ' + json.dumps(ev)[:1500], flush=True)
        self.send_response(204)
        self.end_headers()


def serve():
    srv = http.server.ThreadingHTTPServer(('127.0.0.1', PORT), Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    log('server on', BASE)


def wait_ev(pred, timeout):
    deadline = time.time() + timeout
    i = 0
    with CV:
        while True:
            while i < len(EVENTS):
                if pred(EVENTS[i]):
                    return EVENTS[i]
                i += 1
            rem = deadline - time.time()
            if rem <= 0:
                return None
            CV.wait(rem)


def mark():
    with CV:
        return len(EVENTS)


def since(n):
    with CV:
        return EVENTS[n:]


def sh(cmd, timeout=60, quiet=False):
    try:
        r = subprocess.run(cmd, shell=isinstance(cmd, str), capture_output=True, text=True, timeout=timeout)
        out = (r.stdout + ('\n' + r.stderr if r.stderr.strip() else '')).strip()
        if not quiet:
            log(f'$ {cmd if isinstance(cmd, str) else " ".join(cmd)}  -> rc={r.returncode}\n{out[:6000]}')
        return r.returncode, r.stdout.strip(), r.stderr.strip()
    except subprocess.TimeoutExpired:
        log(f'$ {cmd}  -> TIMEOUT after {timeout}s')
        return None, '', 'timeout'


def osa(script, timeout=25):
    return sh(['osascript', '-e', script], timeout=timeout)


def shot(label):
    png = os.path.join(tempfile.gettempdir(), f'shot-{label}.png')
    if sys.platform == 'darwin':
        sh(['screencapture', '-x', png], quiet=True)
        sh(['sips', '-Z', '900', png], quiet=True)
    else:
        sh(f'import -window root -resize 900x900 {png}', quiet=True)
    try:
        data = base64.b64encode(open(png, 'rb').read()).decode()
        print(f'SCREENSHOT {label} BEGIN', flush=True)
        for i in range(0, len(data), 4000):
            print(data[i:i + 4000])
        print(f'SCREENSHOT {label} END', flush=True)
    except OSError as e:
        log('no screenshot', e)


def summarize(n, title):
    evs = since(n)
    log(f'--- {title}: {len(evs)} events')
    for e in evs:
        keep = {k: v for k, v in e.items() if k not in ('ua',)}
        print('   ', json.dumps(keep)[:600])


# ------------------------------------------------------------------------------------------
# Safari
# ------------------------------------------------------------------------------------------
USER_TCC = os.path.expanduser('~/Library/Application Support/com.apple.TCC/TCC.db')
PER_SITE = os.path.expanduser('~/Library/Safari/PerSitePreferences.db')


def tcc_allow_safari():
    """Lets the processes of the job send Apple events to Safari: the rows that the dialog of TCC
    would add once a person clicked Allow (hosted-compute-agent is the responsible process)."""
    req = os.path.join(tempfile.gettempdir(), 'safari.csreq')
    sh(f"echo 'identifier \"com.apple.Safari\" and anchor apple' | csreq -r- -b {req}")
    blob = open(req, 'rb').read().hex()
    for client in ['/opt/hca/hosted-compute-agent', '/usr/bin/osascript', '/bin/bash']:
        sql = ("INSERT OR REPLACE INTO access (service, client, client_type, auth_value, auth_reason, auth_version, csreq, "
               "policy_id, indirect_object_identifier_type, indirect_object_identifier, indirect_object_code_identity, flags, "
               "last_modified, pid, pid_version, boot_uuid, last_reminded) VALUES ('kTCCServiceAppleEvents', "
               f"'{client}', 1, 2, 3, 1, NULL, NULL, 0, 'com.apple.Safari', X'{blob}', NULL, "
               "CAST(strftime('%s','now') AS INTEGER), NULL, NULL, 'UNUSED', CAST(strftime('%s','now') AS INTEGER))")
        sh(['sudo', 'sqlite3', USER_TCC, sql])
    sh(['sudo', 'sqlite3', USER_TCC, "select service, client, auth_value, auth_reason, indirect_object_identifier from access "
        "where service = 'kTCCServiceAppleEvents'"])
    sh('sudo pkill -x tccd; sleep 1; pgrep -lx tccd')


def quit_safari():
    sh(['osascript', '-e', 'quit app "Safari"'], timeout=20)
    for _ in range(40):
        if subprocess.run(['pgrep', '-x', 'Safari'], capture_output=True).returncode != 0:
            break
        time.sleep(0.25)
    sh('pkill -x Safari; true', quiet=True)
    time.sleep(1)


def popup_pref(value, domain='127.0.0.1'):
    sql = ("INSERT OR REPLACE INTO preference_values (domain, preference, preference_value) VALUES "
           f"('{domain}', 'PerSitePreferencesPopUpWindow', {value}); "
           "INSERT OR REPLACE INTO default_preferences (preference, default_value) VALUES "
           f"('PerSitePreferencesPopUpWindow', {value});")
    sh(['sqlite3', PER_SITE, sql])
    sh(['sqlite3', PER_SITE, 'select * from preference_values; select * from default_preferences;'])


def popup_works(label, wait=20):
    n = mark()
    sh(['open', '-a', 'Safari', BASE + f'popup.html?try={label}'])
    ev = wait_ev(lambda e: e.get('kind') == 'open' and e.get('how') == 'after-fetch'
                 and e.get('page') == f'popup.html?try={label}', wait)
    summarize(n, f'popup, {label}')
    opens = [e for e in since(n) if e.get('kind') == 'open']
    return ev is not None and all(e.get('ok') for e in opens)


def safari():
    sh('sw_vers; sysctl -n machdep.cpu.brand_string; sysctl -n hw.ncpu; '
       'defaults read /Applications/Safari.app/Contents/Info.plist CFBundleShortVersionString')
    serve()
    tcc_allow_safari()

    # 1. AppleScript to Safari, now allowed.
    osa('tell application "Safari" to return id of every window', timeout=40)
    time.sleep(3)
    osa('tell application "Safari" to return id of every window')
    shot('after-tcc')

    # 2. Pop-ups allowed for the origin, in the per-site preferences of Safari.
    quit_safari()
    allowed = None
    for value in [2, 0, 1, 3]:
        popup_pref(value)
        if popup_works(f'persite{value}'):
            allowed = value
            log(f'POPUPS ALLOWED with PerSitePreferencesPopUpWindow = {value}')
            break
        shot(f'popup-persite{value}')
        quit_safari()
    if allowed is None:
        # What Settings > Websites shows, to script it as a person would.
        osa('tell application "Safari" to activate\ndelay 0.5\n'
            'tell application "System Events" to keystroke "," using command down')
        time.sleep(2)
        osa('tell application "System Events" to tell process "Safari" to return name of every window')
        osa('tell application "System Events" to tell process "Safari" to return entire contents of front window', timeout=60)
        shot('settings')
        quit_safari()

    # 3. The bfcache: a tab at bf-a, set to bf-b like the address bar, and Back two ways.
    sh(['open', '-a', 'Safari', BASE + 'bf-a.html?how=start'])
    time.sleep(12)
    for how in ['keystroke', 'menu', 'keystroke2']:
        n = mark()
        osa('tell application "Safari" to tell front window to set current tab to '
            f'(make new tab with properties {{URL:"{BASE}bf-a.html?how={how}"}})')
        time.sleep(3)
        osa(f'tell application "Safari" to set URL of current tab of front window to "{BASE}bf-b.html?how={how}"')
        time.sleep(3)
        if how.startswith('keystroke'):
            osa('tell application "Safari" to activate\ndelay 0.5\n'
                'tell application "System Events" to keystroke "[" using command down')
        else:
            osa('tell application "Safari" to activate\ndelay 0.5\n'
                'tell application "System Events" to tell process "Safari" to click menu item "Back" of menu "History" of menu bar 1')
        time.sleep(4)
        summarize(n, f'bfcache, Back by {how}')
    osa('tell application "Safari" to return {id, name} of every window')

    # 4. A private window, by the menu of Safari, and the OPFS in it.
    n = mark()
    osa('tell application "Safari" to tell front window to set current tab to '
        f'(make new tab with properties {{URL:"{BASE}opfs.html?ctx=normal"}})')
    time.sleep(3)
    osa('tell application "Safari" to activate\ndelay 0.5\n'
        'tell application "System Events" to tell process "Safari" to click menu item "New Private Window" of menu "File" of menu bar 1')
    time.sleep(2)
    osa(f'tell application "Safari" to set URL of current tab of front window to "{BASE}opfs.html?ctx=private"')
    time.sleep(5)
    osa('tell application "Safari" to return {id, name} of every window')
    summarize(n, 'OPFS in a normal and a private window')
    shot('private')

    # 5. Nested Workers and the prerender, in the normal window.
    n = mark()
    osa('tell application "Safari" to tell window 2 to set current tab to '
        f'(make new tab with properties {{URL:"{BASE}nested.html"}})')
    time.sleep(5)
    summarize(n, 'nested Workers')
    n = mark()
    osa('tell application "Safari" to tell window 2 to set current tab to '
        f'(make new tab with properties {{URL:"{BASE}prerender-a.html"}})')
    time.sleep(4)
    osa(f'tell application "Safari" to set URL of current tab of window 2 to "{BASE}prerender-b.html"')
    time.sleep(4)
    summarize(n, 'prerender')
    quit_safari()


# ------------------------------------------------------------------------------------------
# Firefox under Xvfb, with xdotool.
# ------------------------------------------------------------------------------------------
FIREFOX_PREFS = {
    'browser.shell.checkDefaultBrowser': False,
    'browser.startup.homepage_override.mstone': 'ignore',
    'startup.homepage_welcome_url': '',
    'startup.homepage_welcome_url.additional': '',
    'browser.aboutwelcome.enabled': False,
    'trailhead.firstrun.didSeeAboutWelcome': True,
    'datareporting.policy.dataSubmissionEnabled': False,
    'datareporting.policy.dataSubmissionPolicyBypassNotification': True,
    'toolkit.telemetry.reportingpolicy.firstRun': False,
    'browser.sessionstore.resume_from_crash': False,
    'browser.startup.page': 0,
    'browser.tabs.warnOnClose': False,
    'browser.warnOnQuit': False,
    'app.update.enabled': False,
    'app.update.auto': False,
    'browser.newtabpage.enabled': False,
}


def xdo(*args, timeout=20):
    return sh(['xdotool', *args], timeout=timeout)


def firefox(binary):
    sh(f'{binary} --version; head -2 /etc/os-release; lscpu | grep -E "Model name|^CPU\\(s\\)"; free -g | head -2; '
       f'readlink -f {binary}; ls -la $(dirname $(readlink -f {binary})) | head -30; which firefox; snap list 2>/dev/null | grep -i firefox')
    serve()
    profile = tempfile.mkdtemp(prefix='ffprof-', dir=os.environ.get('RUNNER_TEMP'))

    def write_prefs(extra):
        with open(os.path.join(profile, 'user.js'), 'w') as f:
            for k, v in {**FIREFOX_PREFS, **extra}.items():
                f.write(f'user_pref({json.dumps(k)}, {json.dumps(v)});\n')

    proc = None

    def launch(url):
        nonlocal proc
        proc = subprocess.Popen([binary, '-profile', profile, '-no-remote', '-new-instance', url],
                                start_new_session=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        time.sleep(6)
        xdo('search', '--onlyvisible', '--class', 'firefox')

    def quit():
        nonlocal proc
        if proc:
            try:
                os.killpg(proc.pid, 15)
                proc.wait(15)
            except Exception:  # noqa: BLE001
                os.killpg(proc.pid, 9)
            proc = None
        time.sleep(1)

    def focus_window(name=None):
        rc, out, _ = xdo('search', '--onlyvisible', '--class', 'firefox') if name is None else \
            xdo('search', '--onlyvisible', '--name', name)
        ids = out.split()
        if ids:
            xdo('windowactivate', '--sync', ids[-1])
            xdo('windowfocus', '--sync', ids[-1])
        return ids

    def address(url):
        xdo('key', '--clearmodifiers', 'ctrl+l')
        time.sleep(0.3)
        xdo('type', '--delay', '10', url)
        xdo('key', 'Return')

    # 1. Pop-ups by default.
    write_prefs({})
    n = mark()
    launch(BASE + 'popup.html?try=default')
    time.sleep(4)
    summarize(n, 'popup, Firefox as it is')
    shot('ff-popup-default')

    # 2. The bfcache: the address bar, and Back with Alt+Left.
    for i in range(2):
        n = mark()
        focus_window()
        address(f'{BASE}bf-a.html?i={i}')
        time.sleep(3)
        address(f'{BASE}bf-b.html?i={i}')
        time.sleep(3)
        xdo('key', '--clearmodifiers', 'alt+Left')
        time.sleep(4)
        summarize(n, f'bfcache, Alt+Left ({i})')
    quit()

    # 3. Pop-ups allowed for the origin, by a policy.
    policy = {'policies': {'PopupBlocking': {'Allow': [BASE.rstrip('/')], 'Default': True}}}
    tmp = os.path.join(tempfile.gettempdir(), 'policies.json')
    with open(tmp, 'w') as f:
        json.dump(policy, f)
    sh(f'sudo mkdir -p /etc/firefox/policies && sudo cp {tmp} /etc/firefox/policies/policies.json && '
       f'cat /etc/firefox/policies/policies.json')
    n = mark()
    launch(BASE + 'popup.html?try=policy')
    time.sleep(4)
    summarize(n, 'popup, with the policy')
    shot('ff-popup-policy')

    # 4. A private window (Ctrl+Shift+P) and the OPFS in it; nested Workers; the prerender.
    n = mark()
    focus_window()
    xdo('key', '--clearmodifiers', 'ctrl+t')
    time.sleep(1)
    address(f'{BASE}opfs.html?ctx=normal')
    time.sleep(3)
    xdo('key', '--clearmodifiers', 'ctrl+shift+p')
    time.sleep(3)
    ids = focus_window('Private Browsing')
    log('private windows', ids)
    address(f'{BASE}opfs.html?ctx=private')
    time.sleep(4)
    summarize(n, 'OPFS in a normal and a private window')
    shot('ff-private')
    n = mark()
    focus_window()
    address(f'{BASE}nested.html')
    time.sleep(4)
    summarize(n, 'nested Workers')
    n = mark()
    address(f'{BASE}prerender-a.html')
    time.sleep(4)
    address(f'{BASE}prerender-b.html')
    time.sleep(4)
    summarize(n, 'prerender')
    quit()
    shutil.rmtree(profile, ignore_errors=True)


if __name__ == '__main__':
    if sys.argv[1] == 'safari':
        safari()
    else:
        firefox(sys.argv[sys.argv.index('--binary') + 1])
    log('probe done')
