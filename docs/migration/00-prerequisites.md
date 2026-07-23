# 00 - Prerequisites (per node, bare OS)

Run these on **each** of the three fresh machines before installing any service.
Confirmed baseline: **Ubuntu 24.04.4 LTS**, kernel 6.8, x86_64. Other recent
Ubuntu/Debian releases should work with the same steps.

Do this as `root` (or with `sudo`). The examples assume you have shell access to
each node.

## 1. Service user

All service systemd units run as user **`stackie`** (not per-service users).
Create it on every node with the same name and passwordless sudo:

```bash
id stackie >/dev/null 2>&1 || useradd -m -s /bin/bash stackie
echo 'stackie ALL=(ALL) NOPASSWD:ALL' > /etc/sudoers.d/stackie
chmod 440 /etc/sudoers.d/stackie
```

The service directories under `/opt` must be owned by `stackie` (each service
doc sets this after unpacking).

## 2. SSH trust (control host -> all nodes)

`provision.sh`, `bringup.sh`, `stage_lakehouse.sh`, and `bench/run.sh` all SSH
from one control host (use **stackie1**) to every node **by hostname**, as
`root`, with `BatchMode=yes` (key-only, no prompt). stackie1 must also be able to
SSH to itself.

On the control host (stackie1):

```bash
[ -f /root/.ssh/id_ed25519 ] || ssh-keygen -t ed25519 -N '' -f /root/.ssh/id_ed25519
for h in stackie1 stackie2 stackie3; do ssh-copy-id -o StrictHostKeyChecking=accept-new root@$h; done
# smoke test — all three must print their hostname with no password prompt:
for h in stackie1 stackie2 stackie3; do ssh -o BatchMode=yes root@$h hostname; done
```

(Hostnames resolve via `/etc/hosts`, set in step 8 / by `provision.sh`. Until
then use raw IPs.)

## 3. Java 17

Every JVM service pins `JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64`. Install
the matching OpenJDK on every node:

```bash
apt-get update && apt-get install -y openjdk-17-jdk-headless
java -version   # expect openjdk 17.x
ls -d /usr/lib/jvm/java-17-openjdk-amd64   # this exact path must exist
```

If the distro places JDK 17 at a different path, either symlink it to the path
above or update `JAVA_HOME` consistently in `cluster/cluster.env` and every unit.

## 4. Python 3.12 + uv + shared venv

Spark and Flink workers import the editable `stackie` package from a venv at the
**same filesystem path on every node**. Install Python 3.12 and `uv`:

```bash
apt-get install -y python3.12 python3.12-venv python3-pip
python3 --version   # expect 3.12.x
# uv (installs to ~/.local/bin/uv):
curl -LsSf https://astral.sh/uv/install.sh | sh
uv --version
```

The venv itself is created once from the repo checkout (identical path on all
nodes, e.g. `/home/stackie/DATN/.venv`):

```bash
cd /home/stackie/DATN && uv sync   # creates .venv + editable-installs stackie.*
```

Keep the repo path identical across nodes so `sys.executable` matches (Spark
config sets `spark.pyspark.python = sys.executable`).

## 5. Swap OFF (Doris BE nodes: stackie2, stackie3)

Doris BE requires swap disabled. On the BE nodes:

```bash
swapoff -a
sed -i.bak '/\bswap\b/s/^/#/' /etc/fstab   # keep it off across reboots
# if a systemd swap unit exists (e.g. from a /swapfile):
systemctl mask swap.target 2>/dev/null || true
free -h   # Swap total should be 0
```

(stackie1 may keep swap; it runs FE, not BE.)

## 6. sysctl + ulimits for Doris BE

Doris BE needs a high mmap count and file-descriptor limit. On the BE nodes:

```bash
cat >/etc/sysctl.d/99-doris.conf <<'EOF'
vm.max_map_count = 2000000
vm.overcommit_memory = 1
EOF
sysctl --system

# fd limit (the doris-be.service unit also sets LimitNOFILE=655350):
cat >/etc/security/limits.d/99-doris.conf <<'EOF'
stackie soft nofile 655350
stackie hard nofile 655350
EOF
```

## 7. Firewall (iptables-persistent)

The live cluster uses `iptables-persistent` / `netfilter-persistent` (installed
after the 2026-06-09 Kinsing incident). Install it and allow intra-cluster
traffic; keep the C2-DROP hardening that `cluster/check_infection.sh` verifies.

```bash
apt-get install -y iptables-persistent netfilter-persistent netcat-openbsd
```

Minimum policy: allow all traffic **between the three node IPs** (services use
many ports: Kafka 9092/9093, Doris 8030/9030/9020/9010/9060/9050/8060/8040,
Spark 7077/8090/8091, Flink 6123/8081, RustFS 9000/9001, Grafana 3000, Gravitino
9181), allow SSH from your admin network, and drop the known C2 hosts. Example
skeleton (adapt IP set to the new cluster):

```bash
for peer in <STACKIE1_IP> <STACKIE2_IP> <STACKIE3_IP>; do
  iptables -A INPUT -s $peer -j ACCEPT
done
# known-bad C2 from the incident (kept as defense-in-depth):
for bad in 80.64.16.241 179.43.139.83 46.4.121.243; do
  iptables -A OUTPUT -d $bad -j DROP; iptables -A INPUT -s $bad -j DROP
done
netfilter-persistent save
```

Also confirm SSH password auth is off (`PasswordAuthentication no` in
`/etc/ssh/sshd_config`) — the incident entered by SSH brute force. Run
`bash cluster/check_infection.sh` after bring-up to validate the hardening
baseline.

## 8. Hostname + /etc/hosts

The whole design addresses nodes by the names `stackie1/2/3`. `provision.sh`
sets both the managed `/etc/hosts` block and each node's `hostnamectl` name from
`cluster.env`. You can let Phase B do it, or seed it now so SSH-by-name works:

```bash
cat >>/etc/hosts <<EOF
# >>> stackie cluster
<STACKIE1_IP> stackie1
<STACKIE2_IP> stackie2
<STACKIE3_IP> stackie3
# <<< stackie cluster
EOF
hostnamectl set-hostname stackieN   # N = this node's number
```

## Checklist before moving on

- [ ] `stackie` user + passwordless sudo on all 3 nodes
- [ ] Key-only SSH from stackie1 to stackie1/2/3 as root (BatchMode works)
- [ ] Java 17 at `/usr/lib/jvm/java-17-openjdk-amd64` on all 3
- [ ] Python 3.12 + uv on all 3; `uv sync` done at identical repo path
- [ ] Swap OFF on stackie2/3, persisted
- [ ] Doris sysctl + ulimits on stackie2/3
- [ ] iptables-persistent installed; intra-cluster allowed; SSH password auth off
- [ ] Names resolve: `getent hosts stackie1 stackie2 stackie3`

Next: `01-chrony.md`.
