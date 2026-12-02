let
    Files = Folder.Files("D:\Real-Time-Supply-Chain-Monitoring-Platform\exports\dwh\20261202102710\FACT_SHIPMENTS"),
    Parquets = Table.SelectRows(Files, each Text.EndsWith([Name], ".parquet")),
    Source = Parquet.Document(Parquets{0}[Content])
in
    Source
