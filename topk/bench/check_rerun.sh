#!/usr/bin/env bash
# Quick status of the clean re-run. Used by the monitoring loop.
cd "$(dirname "$0")/.."
LOG=$(ls -t results/idea6/_rerun_clean_*.log 2>/dev/null | head -1)
echo "== $(date '+%F %T') re-run status =="
echo "driver:  $(pgrep -f '[r]erun_clean' >/dev/null && echo ALIVE || echo DEAD)"
echo "run.sh:  $(pgrep -f '[b]ench.run.sh' >/dev/null && echo running || echo idle)"
echo "engines: spark=$(pgrep -f '[d]eploy.master.Master' >/dev/null && echo up || echo down) flink=$(pgrep -f '[S]tandaloneSession' >/dev/null && echo up || echo down)  submit=$(pgrep -fc '[s]park-submit') flinkjob=$(pgrep -fc '[T]askManagerRunner') python=$(pgrep -fc '[p]roducer.producer')"
echo "bench_results clean rows: $(mysql -h stackie1 -P 9030 -u root -pStackie@DATN253 ufms -N -B -e 'SELECT COUNT(*) FROM bench_results;' 2>/dev/null)"
echo "stackie1 load: $(cut -d' ' -f1-3 /proc/loadavg)"
echo "-- current phase --"; grep -E '====+ PHASE|--- S[0-9]' "$LOG" 2>/dev/null | tail -2
echo "-- last RUN + isolation line --"; grep -E '=== RUN:|\[svc\] isolated' "$LOG" 2>/dev/null | tail -2
echo "-- recent errors/warns --"; grep -iE 'ERROR|WARN|Traceback' "$LOG" 2>/dev/null | tail -3
echo "-- last 2 log lines --"; tail -2 "$LOG" 2>/dev/null
