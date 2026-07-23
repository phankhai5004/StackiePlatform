# 01 - chrony (time sync)

**Role:** LAN time coherence across the 3 nodes. stackie1 is a **local
stratum-8 server** (no upstream NTP is reachable from this cluster - firewall
blocks UDP 123 returns); stackie2/3 are **clients** pointing at stackie1.
Guarantees LAN coherence (offsets ~10-100 us), not absolute UTC. Declared in the
thesis Threats to Validity; fine for hop-delta latency measurement.

**Nodes:** all three (server on stackie1, client on 2/3).
**Dependencies:** none (install first).

## Install

```bash
apt-get install -y chrony     # on every node
```

## Config

The configs are checked into the repo and pushed by `provision.sh`:

- `cluster/templates/chrony/server.conf.tmpl` -> `/etc/chrony/chrony.conf` on stackie1
- `cluster/templates/chrony/client.conf` -> `/etc/chrony/chrony.conf` on stackie2/3

You do **not** hand-write these. `provision.sh` fills the `@@CHRONY_ALLOW@@`
placeholder in the server template with the three node IPs from `cluster.env`.
Reference of what gets written:

**stackie1 (server):**
```
local stratum 8
allow <STACKIE1_IP>
allow <STACKIE2_IP>
allow <STACKIE3_IP>
makestep 1.0 3
rtcsync
driftfile /var/lib/chrony/chrony.drift
logdir /var/log/chrony
```

**stackie2/3 (client):**
```
server stackie1 iburst prefer
makestep 1.0 3
rtcsync
driftfile /var/lib/chrony/chrony.drift
logdir /var/log/chrony
```

## Service

chrony ships its own distro systemd unit (`chrony.service`) - no custom unit
needed. It is enabled by default. `provision.sh` pushes the config; `bringup.sh`
restarts chrony first in the start sequence.

```bash
systemctl enable --now chrony
systemctl restart chrony    # after provision.sh pushes the config
```

## Verify

```bash
# on stackie1 (server): no sources, serves its own clock
chronyc tracking            # Stratum: 8, Ref ID for local
# on stackie2/3 (clients): stackie1 as the source
chronyc sources -v          # ^* stackie1 with a small offset
chronyc sourcestats
```

Clients should show offsets in the tens of microseconds. If a client cannot
reach stackie1, check the firewall allows UDP 123 between node IPs.

## Pitfalls

- No upstream NTP: `chronyc sources` on stackie1 is intentionally empty. Do not
  add public pool servers expecting them to work - the cluster network blocks
  the return path.
- Absolute wall-clock may drift from true UTC. Only inter-node deltas are
  trustworthy. Keep this in the thesis Threats to Validity.
