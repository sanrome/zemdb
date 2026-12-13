#!/bin/bash
# Spike S1 of 4.6 in Safari (macos runner): questions 1 and 3 by Vite, then question 2.
set -u
cd "$(dirname "$0")"
here=$(pwd)
wait_file() { for _ in $(seq 1 "$2"); do [ -s "$1" ] && return 0; sleep 1; done; return 1; }

echo "== Safari $(defaults read /Applications/Safari.app/Contents/Info CFBundleShortVersionString) on $(sw_vers -productVersion), $(sysctl -n machdep.cpu.brand_string)"

# Questions 1 and 3: each case, a Vite server and a tab of Safari.
vite_case() { # app label port env... -- args...
  local app=$1 label=$2 port=$3; shift 3
  local out="$here/results-safari.jsonl.$label"; rm -f "$out"
  (cd "$app" && env SPIKE_OUT="$out" "$@" > "$here/vite-$label.log" 2>&1) &
  local pid=$!
  for _ in $(seq 1 60); do curl -s -o /dev/null "http://localhost:$port/" && break; sleep 1; done
  open -a Safari "http://localhost:$port/"
  if wait_file "$out" 60; then echo "== $label: $(cat "$out")"; else echo "== $label: no result"; tail -5 "$here/vite-$label.log"; fi
  pkill -P $pid; kill $pid 2>/dev/null; pkill -f "vite.*$port" ; sleep 2
}
vite_case app-tgz tgz-dev 5173 npx vite --force
vite_case app-tgz tgz-dev-exclude 5173 SPIKE_EXCLUDE=1 npx vite --force
vite_case app path-dev-allow 5173 SPIKE_ALLOW=1 npx vite --force
(cd app-tgz && rm -rf dist && npx vite build > /dev/null 2>&1)
vite_case app-tgz tgz-preview 4173 npx vite preview
osascript -e 'quit app "Safari"'; sleep 3; pkill -9 Safari; sleep 2

# Question 2: a lead tab hidden for `hidden` seconds, a follow tab in front.
cd safari && node server.mjs & server=$!
sleep 1
bring_back() { # the tab whose URL has $1, to the front
  osascript <<OSA
tell application "Safari"
  repeat with w in windows
    repeat with t in tabs of w
      if URL of t contains "$1" then
        set current tab of w to t
        set index of w to 1
        return "back: " & (URL of t)
      end if
    end repeat
  end repeat
  return "not found"
end tell
OSA
}
for mode in ${OPEN_MODES:-}; do
  run="$mode-$(date +%s)"
  echo "== question 2, mode $mode, run $run"
  open -a Safari "http://127.0.0.1:8090/tab.html?who=lead&run=$run&mode=$mode&after=180"
  sleep 8
  open -a Safari "http://127.0.0.1:8090/tab.html?who=follow&run=$run"
  sleep "${HIDDEN:-420}"
  bring_back "who=lead&run=$run" 2>&1
  sleep 90
  osascript -e 'tell application "Safari" to get URL of every tab of every window' 2>&1
  osascript -e 'quit app "Safari"'; sleep 3; pkill -9 Safari; sleep 2
done
sudo safaridriver --enable
safaridriver -p 4444 & driver=$!
sleep 2
for mode in none terminate; do
  node safari/driver.mjs "$mode" "${HIDDEN:-420}" 2>&1
done
kill $driver
kill $server
echo "== log"
cat "$here/safari/log.jsonl"
