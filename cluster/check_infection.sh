#!/usr/bin/env bash
# Cluster infection sweep — IoCs from the 2026-06-09 Kinsing/kdevtmpfsi compromise.
# Scans stackie1/2/3 for malware procs, files, cron, systemd, C2 conns, and checks
# that the hardening (airflow locked, SSH password auth off, C2 blocked) still holds.
# Exit 0 = all clean. Prints "ALERT" lines per node if anything is found.
NODES="stackie1 stackie2 stackie3"
C2="80.64.16.241"; C2B="179.43.139.83"; ATTACKER="46.4.121.243"
ALLOWED_USERS="stackie"   # expected uid>=1000 accounts; anything else = rogue
RC=0
for h in $NODES; do
  out=$(ssh -o ConnectTimeout=6 "$h" '
    A=""
    # 1. malware processes
    for n in kdevtmpfsi kinsing watcher; do pgrep -x "$n" >/dev/null 2>&1 && A="$A proc:$n"; done
    # loader crond running from a .configrc dir → caught via exe-path check below
    for p in $(pgrep -x crond 2>/dev/null); do case "$(readlink /proc/$p/exe 2>/dev/null)" in *configrc*) A="$A proc:configrc-crond";; esac; done
    # 2. processes running from deleted binary or /dev/shm,/tmp (miner hiding)
    for p in /proc/[0-9]*; do e=$(readlink "$p/exe" 2>/dev/null); case "$e" in
        /dev/shm/*|/tmp/*|/var/tmp/*) A="$A exe:${p##*/}=$e";;
        *"(deleted)") case "$e" in *python*|*claude*|*/uv) :;; *) A="$A exedel:${p##*/}";; esac;;
    esac; done
    # 3. malware files
    for f in /dev/shm/kdevtmpfsi /etc/kinsing /usr/local/bin/watcher /root/.systemd /tmp/kdevtmpfsi; do
        [ -e "$f" ] && A="$A file:$f"; done
    for d in /home/*/.configrc* /root/.configrc* /tmp/.X*-unix/.rsync /tmp/.rsync; do [ -e "$d" ] && A="$A dir:$d"; done
    # 3b. backdoor SSH keys (Outlaw/Dota known keys)
    grep -rqsE "mdrfckr|ElPatrono" /home/*/.ssh/authorized_keys /root/.ssh/authorized_keys 2>/dev/null && A="$A key:BACKDOOR"
    # 3c. rogue accounts (uid>=1000 not in allowlist; airflow/node were malware vectors)
    for u in $(awk -F: "\$3>=1000 && \$3<65534 {print \$1}" /etc/passwd); do
        case " '"$ALLOWED_USERS"' " in *" $u "*) :;; *) A="$A user:ROGUE-$u";; esac; done
    # 3d. immutable/append-only files in persistence dirs (malware lock trick)
    lsattr -d /etc/sudoers.d/* /home/*/.ssh/authorized_keys 2>/dev/null | grep -qE "^----i|^-----a" && A="$A attr:IMMUTABLE-persist"
    # 3e. orphan NOPASSWD sudoers for non-allowed users
    for f in /etc/sudoers.d/*; do u=$(basename "$f"); case "$f" in *README) continue;; esac
        case " '"$ALLOWED_USERS"' " in *" $u "*) :;; *) grep -qsE "NOPASSWD" "$f" && A="$A sudoers:ROGUE-$u";; esac; done
    # 4. malicious cron
    grep -rqsE "80\.64\.16\.241|/f\.sh|kdevtmpfsi|kinsing|[.]configrc|wget.*\| *sh|curl.*\| *sh" /var/spool/cron /etc/cron* /etc/crontab 2>/dev/null && A="$A cron:malicious"
    # 5. malware systemd units
    ls /etc/systemd/system 2>/dev/null | grep -qiE "4thepool|kinsing|kdev|miner" && A="$A systemd:unit"
    # 6. live C2 / attacker connection
    ss -tnp 2>/dev/null | grep -qE "'"$C2"'|'"$C2B"'|'"$ATTACKER"'" && A="$A net:C2-CONNECTED"
    # --- hardening still in place? ---
    H=""
    # airflow account should be DELETED (preferred) or locked; absent = good
    getent passwd airflow >/dev/null 2>&1 && { passwd -S airflow 2>/dev/null | grep -q " L " || H="$H airflow-UNLOCKED"; }
    [ "$(sshd -T 2>/dev/null | grep -i "^passwordauthentication" | awk "{print \$2}")" = "no" ] || H="$H ssh-PASSWORD-ON"
    iptables -C OUTPUT -d '"$C2"' -j DROP 2>/dev/null || H="$H C2-block-GONE"
    iptables -C OUTPUT -d '"$C2B"' -j DROP 2>/dev/null || H="$H C2B-block-GONE"
    if [ -z "$A" ]; then echo "CLEAN${H:+  [hardening-regressed:$H]}"; else echo "ALERT:$A${H:+  [hardening:$H]}"; fi
  ' 2>&1)
  echo "[$h] $out"
  case "$out" in ALERT*|*regressed*|*hardening:*) RC=1;; CLEAN) :;; *) echo "[$h] (ssh/scan error)"; RC=2;; esac
done
exit $RC
