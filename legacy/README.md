# legacy/

Nothing was deleted. Files superseded by the new architecture were moved here with `git mv` (history preserved):

| Path | Why superseded |
|---|---|
| `kafka_sqlserver/` | Original SQL-Server-staging Kafka consumer/producer: hardcoded host & password, Windows-only auth, 4 of 8 order fields. Replaced by `ingestion/`. |
| `docker-compose.kafka.yml`, `docker-compose.hadoop.yml` | Merged into the root `docker-compose.yml` (same images/ports/volumes). |
| `snowflake_medallion/` | Manual PUT + `CREATE OR REPLACE` bronze/silver/gold scripts. Replaced by the incremental star schema in `snowflake/dwh/` (same database, new schemas). Still runnable stand-alone. |
| `docs_duplicates/` | Byte-identical copies of notebooks that also exist in `notebooks/`. |
