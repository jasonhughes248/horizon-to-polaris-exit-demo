"""Step 8 (optional, needs DBX_PROFILE): Databricks and the same table, after the exit.

Catalog federation is not attempted: Databricks catalog federation has no Iceberg REST
catalog source, so it can't federate Polaris (or any IRC). That is recorded as the result.

The open Iceberg client runs on the same three classic clusters as step 2b, now against
Polaris (HORIZON_DEMO_RW's principal, vended credentials). Each mode writes its own
tagged rows ("databricks <mode> via polaris"); local Spark reads them back through Polaris.
Usage: python -m migration.step8_dbx_polaris
"""

from __future__ import annotations

from migration import dbx
from migration.common import (
    RestCatalog, dbx_writer, names, polaris_principals, polaris_uri, print_writer_summary, recorded_dbx_writes,
    write_state, writer_summary, writer_summary_sql,
)

RW_SECRET_KEY = "polaris-rw-principal"
FEDERATION = "not attempted: Databricks catalog federation does not support Iceberg REST catalogs as a source"


def main() -> None:
    if dbx.skip("step 8"):
        return
    n = names()
    print(f"  Databricks catalog federation to Polaris: {FEDERATION}")
    rw = polaris_principals()["rw"]
    dbx.put_secret(RW_SECRET_KEY, f"{rw['client_id']}:{rw['client_secret']}")
    conf = dbx.iceberg_conf("polaris", polaris_uri(), n.database, RW_SECRET_KEY, "PRINCIPAL_ROLE:ALL")
    print("  Apache Iceberg REST client to Polaris on classic clusters (vended credentials)")
    clusters = dbx.run_cluster_probes(conf, f"polaris.{n.schema}.{n.table}", lambda m: dbx_writer(m, "polaris"))
    dbx.print_cluster_results(clusters)
    writers = dbx.cluster_writes(clusters)

    # Local Spark must see exactly what each Databricks mode said it wrote.
    from spark.sessions import add_polaris_catalogs, spark, table_ref

    s = spark()
    add_polaris_catalogs()
    t = table_ref("polaris_ro")
    s.sql(f"REFRESH TABLE {t}")
    seen = writer_summary(s.sql(writer_summary_sql(t)).collect())
    print_writer_summary("Rows by writer (read by local Spark through Polaris)", seen)
    bad = [f"'{tag}': Databricks wrote {rows}, Spark sees {seen.get(tag)}" for tag, rows in writers.items() if seen.get(tag) != rows]
    # Pre-exit Databricks rows (step 2b) must still be there after the exit.
    bad += [f"pre-exit '{tag}': expected {rows}, got {seen.get(tag)}"
            for tag, rows in recorded_dbx_writes("step2b_dbx_horizon.json").items() if seen.get(tag) != rows]

    head = RestCatalog.polaris("ro").load_table(n.schema, n.table).get("metadata-location")
    if head and writers:
        write_state("last_committed.json", {"metadata_location": head})
    write_state("step8_dbx_polaris.json", {
        "federation": FEDERATION, "clusters": clusters, "writers": writers, "spark_sees": seen,
        "credential_types": {"clusters": "catalog-vended (Polaris)"},
    })
    if bad:
        raise SystemExit("step 8 FAILED:\n  " + "\n  ".join(bad))
    print(f"step 8 complete: cluster writers through Polaris: {', '.join(writers) or 'none'}")


if __name__ == "__main__":
    main()
