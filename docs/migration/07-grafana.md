# 07 - Grafana 13.0.1

**Role:** dashboards over Doris (domain analysis + real-time live-demo). Reads the
`ufms` tables via a **MySQL** datasource pointed at the Doris FE.

**Nodes:** stackie1 only.
**Version:** 13.0.1 (deb install).
**Dependencies:** Doris FE reachable on 9030 (datasource); the `live_cells` /
`live_metrics` / domain tables must exist for panels to render.

## Install

Install from the Grafana APT repository on stackie1:

```bash
apt-get install -y apt-transport-https software-properties-common wget
mkdir -p /etc/apt/keyrings
wget -q -O - https://apt.grafana.com/gpg.key | gpg --dearmor > /etc/apt/keyrings/grafana.gpg
echo "deb [signed-by=/etc/apt/keyrings/grafana.gpg] https://apt.grafana.com stable main" \
  > /etc/apt/sources.list.d/grafana.list
apt-get update
apt-get install -y grafana=13.0.1
/usr/share/grafana/bin/grafana --version   # version 13.0.1
```

Paths (from `/etc/default/grafana-server`): data `/var/lib/grafana`, logs
`/var/log/grafana`, plugins `/var/lib/grafana/plugins`, provisioning
`/etc/grafana/provisioning`, config `/etc/grafana/grafana.ini`.

## Config

**Admin user is `stackie`, not `admin`.** Set it in `/etc/grafana/grafana.ini`
under `[security]`:

```ini
[security]
admin_user = stackie
```

Then reset the admin password (the CLI resets whatever `admin_user` resolves to):

```bash
grafana-cli --homepath /usr/share/grafana --config /etc/grafana/grafana.ini \
  admin reset-admin-password '<SHARED_PASSWORD>'
```

## systemd unit

The deb ships `grafana-server.service`, but the live cluster's copy was edited to
run as **User=stackie / Group=stackie** (not the default `grafana` user). Use the
captured `systemd/grafana-server.service` to preserve that:

```bash
cp docs/migration/systemd/grafana-server.service /etc/systemd/system/
systemctl daemon-reload
systemctl enable --now grafana-server     # live unit is enabled
```

Ensure `stackie` can read/write `/var/lib/grafana`, `/var/log/grafana`, and the
runtime dir:

```bash
chown -R stackie:stackie /var/lib/grafana /var/log/grafana
```

## Bootstrap (one-time)

1. Log in at `http://stackie1:3000` as **stackie** / `<SHARED_PASSWORD>`.
2. Add the **Doris-as-MySQL** datasource:
   - Type MySQL, host `stackie1:9030`, database `ufms`, user `root`, password
     `<SHARED_PASSWORD>`.
   - The dashboards reference datasource **uid `afovk56y8d62oe`** - set that uid
     (or edit the JSON to your new uid before import).
3. Import the checked-in dashboards:
   - `cluster/grafana_bus_domain_dashboard.json` (uid `bus-domain-hcmc`, static
     domain maps over `hot_cells`/`bus_routes`/route tables).
   - `cluster/grafana_realtime_dashboard.json` (uid `bus-realtime`, 5s refresh over
     `live_cells`/`live_metrics`).

## Verify

```bash
systemctl is-active grafana-server
ss -ltn | grep :3000
curl -s http://stackie1:3000/api/health    # {"database":"ok", "version":"13.0.1"}
```

## Pitfalls

- **Admin is `stackie`.** Logging in as `admin` fails - that trips people up.
- **Geomap panels use `markers`, not `heatmap`** (heatmap renders too faint at
  HCMC zoom). Keep the panel type if editing.
- If panels are empty, the underlying `ufms` tables aren't populated yet - run the
  domain build / live demo first.
