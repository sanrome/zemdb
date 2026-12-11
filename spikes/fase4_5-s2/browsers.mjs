// Paso S2 of Fase 4.5 (never merged): the browser as a person drives it. Each one opens tabs and
// windows and navigates them through its own interface, not through a protocol of automation:
//   - Firefox and Chromium (Linux, under Xvfb with a window manager): xdotool sends the keys of a
//     person to the window (Ctrl+T, Ctrl+L and the URL, Return, Alt+<n> or Ctrl+<n> to select a
//     tab, Alt+Left for Back, Ctrl+Shift+P or Ctrl+Shift+N for a private window);
//   - Safari (macOS): AppleScript, to Safari (a new tab, the URL of a tab, as the address bar)
//     and to System Events (the menus of Safari, and its keys: Cmd+[ for Back).
// A tab is `{ win, index }`: its window and its place in it. The driver closes what it opened
// by restarting the browser between scenarios (same profile).
import { execFile, spawn } from 'node:child_process';
import { mkdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { say } from './proxy.mjs';

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

function run(cmd, args, { timeout = 30_000, quiet = false } = {}) {
  return new Promise((resolve) => {
    execFile(cmd, args, { timeout, maxBuffer: 64 * 1024 * 1024 }, (error, stdout, stderr) => {
      const out = { ok: error === null, code: error?.code ?? 0, stdout: stdout.trim(), stderr: stderr.trim(), killed: error?.killed ?? false };
      if (!quiet && (!out.ok || out.stderr)) {
        say(`  ${cmd} ${args.join(' ').slice(0, 300)} -> ${out.killed ? 'timed out' : `code ${out.code}`} ${out.stdout.slice(0, 300)} ${out.stderr.slice(0, 500)}`);
      }
      resolve(out);
    });
  });
}

// A screenshot of the whole screen, printed in base64 in the log (the job keeps no artifact).
export async function screenshot(label) {
  const png = join(tmpdir(), `s2-shot-${Date.now()}.png`);
  if (process.platform === 'darwin') {
    await run('screencapture', ['-x', png], { quiet: true });
    await run('sips', ['-Z', '1000', png], { quiet: true });
  } else {
    await run('import', ['-window', 'root', '-resize', '1000x1000', png], { quiet: true });
  }
  try {
    const data = readFileSync(png).toString('base64');
    console.log(`SCREENSHOT ${label} BEGIN (taken because a page gave no result in time, or the driver failed)`);
    for (let i = 0; i < data.length; i += 4000) {
      console.log(data.slice(i, i + 4000));
    }
    console.log(`SCREENSHOT ${label} END`);
    rmSync(png, { force: true });
  } catch (error) {
    say(`no screenshot ${label}: ${error.message}`);
  }
}

const FIREFOX_PREFS = {
  'browser.shell.checkDefaultBrowser': false,
  'browser.startup.homepage_override.mstone': 'ignore',
  'startup.homepage_welcome_url': '',
  'startup.homepage_welcome_url.additional': '',
  'browser.aboutwelcome.enabled': false,
  'trailhead.firstrun.didSeeAboutWelcome': true,
  'datareporting.policy.dataSubmissionEnabled': false,
  'datareporting.policy.dataSubmissionPolicyBypassNotification': true,
  'toolkit.telemetry.reportingpolicy.firstRun': false,
  'browser.sessionstore.resume_from_crash': false,
  'browser.startup.page': 0,
  'browser.tabs.warnOnClose': false,
  'browser.warnOnQuit': false,
  'app.update.enabled': false,
  'app.update.auto': false,
  'browser.newtabpage.enabled': false,
  // What a person types in the address bar goes as typed.
  'browser.urlbar.autoFill': false,
  'browser.urlbar.suggest.searches': false,
};

// Firefox or Chromium, with xdotool.
export class XdoBrowser {
  constructor({ kind, binary, profile }) {
    this.kind = kind;
    this.binary = binary;
    this.profile = profile;
    this.procs = [];
    this.windows = [];
    // Firefox selects a tab with Alt+<n> on Linux, Chromium with Ctrl+<n>.
    this.selectKey = kind === 'firefox' ? 'alt' : 'ctrl';
    this.privateKey = kind === 'firefox' ? 'ctrl+shift+p' : 'ctrl+shift+n';
  }

  async version() {
    const out = await run(this.binary, ['--version'], { quiet: true });
    return out.stdout.split('\n').pop();
  }

  prepare(profile) {
    mkdirSync(profile, { recursive: true });
    if (this.kind === 'firefox') {
      writeFileSync(join(profile, 'user.js'), Object.entries(FIREFOX_PREFS)
        .map(([name, value]) => `user_pref(${JSON.stringify(name)}, ${JSON.stringify(value)});\n`).join(''));
    }
  }

  args(profile, url) {
    if (this.kind === 'firefox') {
      return ['-profile', profile, '-no-remote', '-new-instance', url];
    }
    return [`--user-data-dir=${profile}`, '--no-first-run', '--no-default-browser-check', '--password-store=basic',
      '--use-mock-keychain', '--disable-search-engine-choice-screen', '--disable-popup-blocking', '--no-sandbox', url];
  }

  async launch(profile, url) {
    this.prepare(profile);
    const before = new Set(await this.allWindows());
    const proc = spawn(this.binary, this.args(profile, url), { detached: true, stdio: 'ignore' });
    proc.on('error', (error) => say(`the browser did not start: ${error.message}`));
    this.procs.push(proc);
    for (let i = 0; i < 120; i += 1) {
      const fresh = (await this.allWindows()).filter((id) => !before.has(id));
      if (fresh.length > 0) {
        await sleep(500);
        const win = { id: fresh[fresh.length - 1], tabs: 1 };
        this.windows.push(win);
        return { win, index: 1 };
      }
      await sleep(500);
    }
    throw new Error('the browser opened no window within 60 s');
  }

  async allWindows() {
    const out = await run('xdotool', ['search', '--onlyvisible', '--class', this.kind === 'firefox' ? 'firefox' : 'chrom'], { quiet: true });
    return out.stdout.split('\n').filter(Boolean);
  }

  // A profile of its own for each launch, so that no tab of an earlier scenario comes back and
  // the places of the tabs are the driver's.
  freshProfile() {
    this.launches = (this.launches ?? 0) + 1;
    const profile = `${this.profile}-${this.launches}`;
    this.profiles = [...(this.profiles ?? []), profile];
    return profile;
  }

  async start(url) {
    return this.launch(this.freshProfile(), url);
  }

  // Another instance with a profile of its own (Firefox's private window has no OPFS).
  async secondProfile(url) {
    return this.launch(this.freshProfile(), url);
  }

  async focus(win) {
    await run('xdotool', ['windowactivate', '--sync', win.id], { timeout: 10_000 });
    await run('xdotool', ['windowfocus', '--sync', win.id], { timeout: 10_000 });
    await sleep(200);
  }

  async key(...keys) {
    await run('xdotool', ['key', '--clearmodifiers', ...keys]);
  }

  async address(url) {
    await this.key('ctrl+l');
    await sleep(300);
    await run('xdotool', ['type', '--delay', '8', url]);
    await sleep(100);
    // Whatever the address bar would complete the URL with, away.
    await this.key('Delete');
    await this.key('Return');
  }

  async newTab(url, win = this.windows[0]) {
    await this.focus(win);
    await this.key('ctrl+t');
    await sleep(700);
    await this.address(url);
    win.tabs += 1;
    return { win, index: win.tabs };
  }

  async privateWindow(url) {
    await this.focus(this.windows[0]);
    const before = new Set(await this.allWindows());
    await this.key(this.privateKey);
    for (let i = 0; i < 40; i += 1) {
      await sleep(250);
      const fresh = (await this.allWindows()).filter((id) => !before.has(id));
      if (fresh.length > 0) {
        const win = { id: fresh[fresh.length - 1], tabs: 1, private: true };
        this.windows.push(win);
        await sleep(500);
        await this.focus(win);
        await this.address(url);
        return { win, index: 1 };
      }
    }
    throw new Error('no private window opened');
  }

  async select(tab) {
    await this.focus(tab.win);
    await this.key(`${this.selectKey}+${tab.index}`);
    await sleep(400);
  }

  async navigate(tab, url) {
    await this.select(tab);
    await this.address(url);
  }

  async back(tab) {
    await this.select(tab);
    await this.key('alt+Left');
  }

  async quit() {
    for (const proc of this.procs) {
      try {
        process.kill(-proc.pid, 'SIGTERM');
      } catch {
        // Gone already.
      }
    }
    const deadline = Date.now() + 20_000;
    for (const proc of this.procs) {
      while (proc.exitCode === null && proc.signalCode === null && Date.now() < deadline) {
        await sleep(200);
      }
      try {
        process.kill(-proc.pid, 'SIGKILL');
      } catch {
        // Gone.
      }
    }
    this.procs = [];
    this.windows = [];
    await sleep(500);
    for (const profile of this.profiles ?? []) {
      rmSync(profile, { recursive: true, force: true, maxRetries: 5, retryDelay: 200 });
    }
    this.profiles = [];
  }
}

// Safari, with AppleScript.
export class SafariBrowser {
  constructor() {
    this.kind = 'safari';
    this.windows = [];
  }

  async version() {
    const plist = '/Applications/Safari.app/Contents/Info.plist';
    const short = await run('defaults', ['read', plist, 'CFBundleShortVersionString'], { quiet: true });
    const build = await run('defaults', ['read', plist, 'CFBundleVersion'], { quiet: true });
    return `Safari ${short.stdout} (${build.stdout})`;
  }

  async osa(script, timeout = 30_000) {
    const out = await run('osascript', ['-e', script], { timeout });
    if (!out.ok) {
      throw new Error(`osascript failed: ${out.killed ? 'timed out' : out.stderr}`);
    }
    return out.stdout;
  }

  async windowIds() {
    const out = await this.osa('tell application "Safari" to return id of every window');
    return out.split(',').map((id) => id.trim()).filter(Boolean);
  }

  async start(url) {
    await run('open', ['-a', 'Safari']);
    await sleep(3000);
    // One window of its own, with the page.
    const id = await this.osa(`tell application "Safari"
  make new document with properties {URL:"${url}"}
  return id of front window
end tell`);
    const win = { id: id.trim(), tabs: 1 };
    this.windows.push(win);
    return { win, index: 1 };
  }

  async newTab(url, win = this.windows[0]) {
    const index = await this.osa(`tell application "Safari"
  tell window id ${win.id}
    set t to make new tab at end of tabs with properties {URL:"${url}"}
    set current tab to t
    return index of t
  end tell
end tell`);
    win.tabs += 1;
    return { win, index: Number(index) };
  }

  async menu(menu, item) {
    await this.osa(`tell application "Safari" to activate
delay 0.3
tell application "System Events" to tell process "Safari" to click menu item "${item}" of menu "${menu}" of menu bar 1`);
  }

  // A window that a menu item of Safari opens, with the URL in its tab, as typed in its address bar.
  async windowBy(click, url, kind) {
    const before = new Set(await this.windowIds());
    await click();
    for (let i = 0; i < 40; i += 1) {
      await sleep(250);
      const fresh = (await this.windowIds()).filter((id) => !before.has(id));
      if (fresh.length > 0) {
        const win = { id: fresh[0], tabs: 1, kind };
        this.windows.push(win);
        await this.osa(`tell application "Safari" to set URL of current tab of window id ${win.id} to "${url}"`);
        return { win, index: 1 };
      }
    }
    throw new Error(`no ${kind} window opened`);
  }

  // File > New Private Window.
  async privateWindow(url) {
    return this.windowBy(() => this.menu('File', 'New Private Window'), url, 'private');
  }

  // File > New Window > New S2 Window: a window of the profile S2 (safari_setup.py profile), with
  // a storage of its own.
  async secondProfile(url) {
    return this.windowBy(() => this.osa(`tell application "Safari" to activate
delay 0.3
tell application "System Events" to tell process "Safari"
  try
    click menu item "New S2 Window" of menu 1 of menu item "New Window" of menu "File" of menu bar 1
  on error
    click menu item "New S2 Window" of menu "File" of menu bar 1
  end try
end tell`), url, 'profile');
  }

  async select(tab) {
    await this.osa(`tell application "Safari"
  set index of window id ${tab.win.id} to 1
  set current tab of window id ${tab.win.id} to tab ${tab.index} of window id ${tab.win.id}
  activate
end tell`);
    await sleep(400);
  }

  // As the address bar: Safari loads the URL in the tab.
  async navigate(tab, url) {
    await this.select(tab);
    await this.osa(`tell application "Safari" to set URL of tab ${tab.index} of window id ${tab.win.id} to "${url}"`);
  }

  // Back, by its key (Cmd+[) in the front window of Safari.
  async back(tab) {
    await this.select(tab);
    await this.osa(`tell application "Safari" to activate
delay 0.2
tell application "System Events" to keystroke "[" using command down`);
  }

  async quit() {
    await run('osascript', ['-e', 'tell application "Safari" to close every window'], { timeout: 20_000 });
    await run('osascript', ['-e', 'quit app "Safari"'], { timeout: 20_000 });
    for (let i = 0; i < 40; i += 1) {
      const out = await run('pgrep', ['-x', 'Safari'], { quiet: true });
      if (!out.ok) {
        break;
      }
      await sleep(250);
    }
    await run('pkill', ['-x', 'Safari'], { quiet: true });
    this.windows = [];
    await sleep(1000);
  }
}
