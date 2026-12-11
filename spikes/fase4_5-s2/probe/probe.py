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
def safari():
    sh('sw_vers; sysctl -n machdep.cpu.brand_string; sysctl -n hw.ncpu; sysctl -n hw.memsize; '
       'defaults read /Applications/Safari.app/Contents/Info.plist CFBundleShortVersionString; '
       'defaults read /Applications/Safari.app/Contents/Info.plist CFBundleVersion; csrutil status; whoami; '
       'node --version; python3 --version')
    # The process chain, for TCC.
    sh('pid=$$; while [ "$pid" -gt 1 ]; do ps -o pid=,ppid=,comm= -p $pid; pid=$(ps -o ppid= -p $pid | tr -d " "); done')
    for db in ['/Library/Application Support/com.apple.TCC/TCC.db',
               os.path.expanduser('~/Library/Application Support/com.apple.TCC/TCC.db')]:
        sh(['sudo', 'sqlite3', db, '.schema access'])
        sh(['sudo', 'sqlite3', db, 'select service, client, client_type, auth_value, auth_reason, '
            'indirect_object_identifier, hex(indirect_object_code_identity) from access order by service'])
    sh('ls -la ~/Library/Containers/com.apple.Safari/Data/Library/Preferences/ ~/Library/Safari/ 2>&1 | head -40')
    sh('defaults read com.apple.Safari 2>&1 | head -60')
    sh('sqlite3 ~/Library/Safari/PerSitePreferences.db .dump 2>&1 | head -40')
    serve()

    # 1. Safari as it is: open -a, AppleScript to Safari, System Events.
    n = mark()
    sh(['open', '-a', 'Safari', BASE + 'popup.html?try=default'])
    time.sleep(8)
    summarize(n, 'popup, Safari as it is')
    osa('tell application "Safari" to return URL of current tab of front window')
    osa('tell application "Safari" to return {name, id} of every window')
    osa('tell application "System Events" to return name of every process whose background only is false')
    osa('tell application "System Events" to tell process "Safari" to return name of every menu item of menu "File" of menu bar 1')
    osa('tell application "System Events" to tell process "Safari" to return name of every menu item of menu "History" of menu bar 1')
    shot('popup-default')

    # 2. The bfcache: a tab at bf-a, set to bf-b like the address bar, and Back three ways.
    for how in ['keystroke', 'menu', 'javascript']:
        n = mark()
        osa('tell application "Safari" to tell front window to set current tab to '
            f'(make new tab with properties {{URL:"{BASE}bf-a.html?how={how}"}})')
        time.sleep(3)
        osa(f'tell application "Safari" to set URL of current tab of front window to "{BASE}bf-b.html?how={how}"')
        time.sleep(3)
        if how == 'keystroke':
            osa('tell application "Safari" to activate\ndelay 0.5\n'
                'tell application "System Events" to keystroke "[" using command down')
        elif how == 'menu':
            osa('tell application "Safari" to activate\ndelay 0.5\n'
                'tell application "System Events" to tell process "Safari" to click menu item "Back" of menu "History" of menu bar 1')
        else:
            osa('tell application "Safari" to do JavaScript "history.back()" in current tab of front window')
        time.sleep(4)
        summarize(n, f'bfcache, Back by {how}')

    # 3. Pop-ups allowed by the preferences of WebKit.
    sh(['osascript', '-e', 'quit app "Safari"'], timeout=20)
    time.sleep(2)
    sh('pkill -x Safari; sleep 1; pgrep -lx Safari')
    for key in ['WebKitJavaScriptCanOpenWindowsAutomatically',
                'com.apple.Safari.ContentPageGroupIdentifier.WebKit2JavaScriptCanOpenWindowsAutomatically',
                'WebKitPreferences.javaScriptCanOpenWindowsAutomatically']:
        sh(['defaults', 'write', 'com.apple.Safari', key, '-bool', 'true'])
    sh('defaults read com.apple.Safari 2>&1 | grep -i -E "window|popup" ')
    n = mark()
    sh(['open', '-a', 'Safari', BASE + 'popup.html?try=defaults'])
    time.sleep(8)
    summarize(n, 'popup, after defaults write')
    shot('popup-defaults')

    # 4. A private window, by the menu of Safari, and the OPFS in it.
    n = mark()
    osa('tell application "Safari" to tell front window to set current tab to '
        f'(make new tab with properties {{URL:"{BASE}opfs.html?ctx=normal"}})')
    time.sleep(3)
    osa('tell application "Safari" to activate\ndelay 0.5\n'
        'tell application "System Events" to tell process "Safari" to click menu item "New Private Window" of menu "File" of menu bar 1')
    time.sleep(2)
    osa(f'tell application "Safari" to set URL of current tab of front window to "{BASE}opfs.html?ctx=private"')
    time.sleep(4)
    osa('tell application "Safari" to return {name, id} of every window')
    summarize(n, 'OPFS in a normal and a private window')
    shot('private')

    # 5. Nested Workers and the prerender.
    n = mark()
    osa('tell application "Safari" to tell window 1 to set current tab to '
        f'(make new tab with properties {{URL:"{BASE}nested.html"}})')
    time.sleep(4)
    summarize(n, 'nested Workers')
    n = mark()
    osa('tell application "Safari" to tell window 1 to set current tab to '
        f'(make new tab with properties {{URL:"{BASE}prerender-a.html"}})')
    time.sleep(4)
    osa(f'tell application "Safari" to set URL of current tab of window 1 to "{BASE}prerender-b.html"')
    time.sleep(4)
    summarize(n, 'prerender')
    sh('pkill -x Safari')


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
