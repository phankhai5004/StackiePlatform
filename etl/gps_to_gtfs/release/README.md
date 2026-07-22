# release/

The production version of the GPS→GTFS pipeline — cluster-mode (`applyInPandas` via `spark://103.75.183.3:7077`), all schema/idempotency fixes applied, `gps_mapping.py` vectorized (~30x end-to-end speedup over the pre-vectorization version, validated bit-identical on real trips via `scripts/validate_trajectory_mapping.py`).

Matches what's deployed at `/opt/gps_to_gtfs_cluster` on stackie3. `hybrid/` and `optimized/` are earlier development variants and are not kept in sync with this folder going forward.

See `../VARIANTS.md` for a detailed comparison of all four pipeline variants, the bug-fix history, and performance measurements.
