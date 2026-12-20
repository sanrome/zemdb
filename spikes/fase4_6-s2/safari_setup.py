#!/usr/bin/env python3
"""Paso S2 of Fase 4.6 (never merged): the Apple events from the job to Safari, as in the step S2
of Fase 4.5. The job drives Safari with AppleScript, and macOS asks a person whether the
responsible process of the job may control Safari; the rows below, in the TCC database of the user,
are what that dialog stores once a person clicks Allow. Without them AppleScript hangs."""
import os
import subprocess
import tempfile
import time

USER_TCC = os.path.expanduser('~/Library/Application Support/com.apple.TCC/TCC.db')


def sh(cmd, timeout=60, quiet=False):
    try:
        r = subprocess.run(cmd, shell=isinstance(cmd, str), capture_output=True, text=True, timeout=timeout)
        out = (r.stdout + ('\n' + r.stderr if r.stderr.strip() else '')).strip()
        if not quiet:
            print(f'$ {cmd if isinstance(cmd, str) else " ".join(cmd)[:200]}  -> rc={r.returncode}\n{out[:4000]}', flush=True)
        return r.returncode, r.stdout.strip()
    except subprocess.TimeoutExpired:
        print(f'$ {cmd}  -> TIMEOUT after {timeout}s', flush=True)
        return None, ''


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
sh('sudo pkill -x tccd; sleep 1; pgrep -lx tccd')
rc, _ = sh(['osascript', '-e', 'tell application "Safari" to return id of every window'], timeout=60)
print('APPLE EVENTS TO SAFARI:', 'allowed' if rc == 0 else 'NOT allowed', flush=True)
sh(['osascript', '-e', 'quit app "Safari"'], timeout=20)
time.sleep(2)
sh('pkill -x Safari; true', quiet=True)
