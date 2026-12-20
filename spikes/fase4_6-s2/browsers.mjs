// Paso S2 of Fase 4.6 (never merged): the browser as a person drives it, through its own
// interface and not through a protocol of automation, in one window whose tabs are counted from 1:
//   - Safari (macOS): AppleScript, to Safari (a new tab, the URL of a tab as its address bar, the
//     tab in front, closing a tab) and to System Events (Cmd+[ for Back);
//   - Chrome and Firefox (Linux, under Xvfb with a window manager), to try the driver: xdotool
//     sends the keys of a person (Ctrl+T, Ctrl+L and the URL, Ctrl+<n> or Alt+<n>, Alt+Left,
//     Ctrl+W).
import { execFile, spawn } from 'node:child_process';
import { mkdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

export const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const T0 = Date.now();
export const say = (...args) => console.log(`[${((Date.now() - T0) / 1000).toFixed(1)}]`, ...args);

function run(cmd, args, { timeout = 30_000, quiet = false } = {}) {
  return new Promise((resolve) => {
    execFile(cmd, args, { timeout, maxBuffer: 64 * 1024 * 1024 }, (error, stdout, stderr) => {
      const out = { ok: error === null, stdout: String(stdout).trim(), stderr: String(stderr).trim(), killed: error?.killed ?? false };
      if (!quiet && !out.ok) say(`  ${cmd} ${args.join(' ').slice(0, 200)} -> ${out.killed ? 'timed out' : 'failed'} ${out.stderr.slice(0, 400)}`);
      resolve(out);
    });
  });
}

// The whole screen, printed in base64 in the log (the job keeps it as text only).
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
    console.log(`SCREENSHOT ${label} BEGIN`);
    for (let i = 0; i < data.length; i += 4000) console.log(data.slice(i, i + 4000));
    console.log(`SCREENSHOT ${label} END`);
    rmSync(png, { force: true });
  } catch (error) {
    say(`no screenshot ${label}: ${error.message}`);
  }
}

export class Safari {
  constructor() {
    this.kind = 'safari';
    this.win = null;
    this.tabs = 0;
  }

  async version() {
    const plist = '/Applications/Safari.app/Contents/Info.plist';
    const short = await run('defaults', ['read', plist, 'CFBundleShortVersionString'], { quiet: true });
    const build = await run('defaults', ['read', plist, 'CFBundleVersion'], { quiet: true });
    return `Safari ${short.stdout} (${build.stdout})`;
  }

  async osa(script, timeout = 30_000) {
    const out = await run('osascript', ['-e', script], { timeout });
    if (!out.ok) throw new Error(`osascript failed: ${out.killed ? 'timed out' : out.stderr}`);
    return out.stdout;
  }

  async start(url) {
    await run('open', ['-a', 'Safari']);
    await sleep(3000);
    this.win = (await this.osa(`tell application "Safari"
  make new document with properties {URL:"${url}"}
  set index of front window to 1
  activate
  return id of front window
end tell`)).trim();
    this.tabs = 1;
    return 1;
  }

  async newTab(url) {
    const index = await this.osa(`tell application "Safari"
  tell window id ${this.win}
    set t to make new tab at end of tabs with properties {URL:"${url}"}
    set current tab to t
    return index of t
  end tell
end tell`);
    this.tabs += 1;
    return Number(index);
  }

  async select(index) {
    await this.osa(`tell application "Safari"
  set index of window id ${this.win} to 1
  set current tab of window id ${this.win} to tab ${index} of window id ${this.win}
  activate
end tell`);
    await sleep(300);
  }

  // As the address bar: Safari loads the URL in the tab.
  async navigate(index, url) {
    await this.select(index);
    await this.osa(`tell application "Safari" to set URL of tab ${index} of window id ${this.win} to "${url}"`);
  }

  // Back, by its key (Cmd+[).
  async back(index) {
    await this.select(index);
    await this.osa(`tell application "Safari" to activate
delay 0.2
tell application "System Events" to keystroke "[" using command down`);
  }

  async close(index) {
    await this.osa(`tell application "Safari" to close tab ${index} of window id ${this.win}`);
    this.tabs -= 1;
    await sleep(300);
  }

  async quit() {
    await run('osascript', ['-e', 'tell application "Safari" to close every window'], { timeout: 20_000 });
    await run('osascript', ['-e', 'quit app "Safari"'], { timeout: 20_000 });
    for (let i = 0; i < 40; i += 1) {
      if (!(await run('pgrep', ['-x', 'Safari'], { quiet: true })).ok) break;
      await sleep(250);
    }
    await run('pkill', ['-x', 'Safari'], { quiet: true });
    await sleep(1000);
  }
}

const FIREFOX_PREFS = {
  'browser.shell.checkDefaultBrowser': false,
  'browser.startup.homepage_override.mstone': 'ignore',
  'startup.homepage_welcome_url': '',
  'browser.aboutwelcome.enabled': false,
  'datareporting.policy.dataSubmissionEnabled': false,
  'toolkit.telemetry.reportingpolicy.firstRun': false,
  'browser.sessionstore.resume_from_crash': false,
  'browser.startup.page': 0,
  'browser.tabs.warnOnClose': false,
  'browser.warnOnQuit': false,
  'app.update.auto': false,
  'browser.newtabpage.enabled': false,
  'browser.urlbar.autoFill': false,
  'browser.urlbar.suggest.searches': false,
};

export class Xdo {
  constructor({ kind, binary, profile }) {
    this.kind = kind;
    this.binary = binary;
    this.profile = profile;
    this.proc = null;
    this.win = null;
    this.tabs = 0;
    // Firefox selects a tab with Alt+<n> on Linux, Chrome with Ctrl+<n>.
    this.selectKey = kind === 'firefox' ? 'alt' : 'ctrl';
  }

  async version() {
    return (await run(this.binary, ['--version'], { quiet: true })).stdout.split('\n').pop();
  }

  async windows() {
    const out = await run('xdotool', ['search', '--onlyvisible', '--class', this.kind === 'firefox' ? 'firefox' : 'chrom'], { quiet: true });
    return out.stdout.split('\n').filter(Boolean);
  }

  async start(url) {
    rmSync(this.profile, { recursive: true, force: true });
    mkdirSync(this.profile, { recursive: true });
    let args;
    if (this.kind === 'firefox') {
      writeFileSync(join(this.profile, 'user.js'), Object.entries(FIREFOX_PREFS)
        .map(([name, value]) => `user_pref(${JSON.stringify(name)}, ${JSON.stringify(value)});\n`).join(''));
      args = ['-profile', this.profile, '-no-remote', '-new-instance', url];
    } else {
      args = [`--user-data-dir=${this.profile}`, '--no-first-run', '--no-default-browser-check', '--password-store=basic',
        '--use-mock-keychain', '--disable-search-engine-choice-screen', '--no-sandbox', '--window-size=1200,850', url];
    }
    const before = new Set(await this.windows());
    this.proc = spawn(this.binary, args, { detached: true, stdio: 'ignore' });
    for (let i = 0; i < 120; i += 1) {
      const fresh = (await this.windows()).filter((id) => !before.has(id));
      if (fresh.length > 0) {
        await sleep(1000);
        this.win = fresh[fresh.length - 1];
        this.tabs = 1;
        return 1;
      }
      await sleep(500);
    }
    throw new Error('the browser opened no window within 60 s');
  }

  async focus() {
    await run('xdotool', ['windowactivate', '--sync', this.win], { timeout: 10_000 });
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
    await this.key('Delete');
    await this.key('Return');
  }

  async newTab(url) {
    await this.focus();
    await this.key('ctrl+t');
    await sleep(700);
    await this.address(url);
    this.tabs += 1;
    return this.tabs;
  }

  async select(index) {
    await this.focus();
    await this.key(`${this.selectKey}+${index}`);
    await sleep(400);
  }

  async navigate(index, url) {
    await this.select(index);
    await this.address(url);
  }

  async back(index) {
    await this.select(index);
    await this.key('alt+Left');
  }

  async close(index) {
    await this.select(index);
    await this.key('ctrl+w');
    this.tabs -= 1;
    await sleep(400);
  }

  async quit() {
    if (this.proc !== null) {
      try { process.kill(-this.proc.pid, 'SIGTERM'); } catch { /* gone */ }
      await sleep(3000);
      try { process.kill(-this.proc.pid, 'SIGKILL'); } catch { /* gone */ }
    }
    this.proc = null;
  }
}
