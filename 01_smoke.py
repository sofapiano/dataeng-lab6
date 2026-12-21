"""Смоук-тест: Spark + PyIceberg + RustFS работают вместе.
Запуск: python -X utf8 01_smoke.py [--keep]
"""
from __future__ import annotations

import sys

import pyarrow as pa
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import IdentityTransform
from pyiceberg.types import DoubleType, LongType, NestedField, StringType

from src.config import load_settings
from src.lake import (ensure_bucket, get_catalog, get_spark, s3_client,
                      spark_to_parquet, upload_and_register)

KEEP = "--keep" in sys.argv
s = load_settings()
print(f"warehouse = {s.warehouse}")
print(f"catalog   = {s.catalog_uri}")

# 1. Хранилище
ensure_bucket()

# 2. Каталог и неймспейсы (= базы данных внутри каталога)
cat = get_catalog()
for ns in ("bronze", "silver", "gold", "sandbox"):
    cat.create_namespace_if_not_exists(ns)
print("неймспейсы:", cat.list_namespaces())

# 3. Spark
spark = get_spark("smoke")
print("Spark", spark.version, "| master", spark.sparkContext.master)

# 4. Мостик Spark -> Parquet -> S3 -> Iceberg (схема вся строковая, как bronze)
df = spark.createDataFrame(
    [("1", "Android-разработчик", "2024-08-01"),
     ("2", "iOS Developer", "2024-08-15"),
     ("3", "Python Backend Developer", "2024-09-02")],
    ["vacancy_id", "name", "published_at"],
)
raw = cat.create_table(
    "sandbox.raw_demo",
    schema=pa.schema([(c, pa.string()) for c in df.columns]),
    properties={"format-version": "2"},
)
upload_and_register(raw, spark_to_parquet(df, "smoke_raw", n_files=1))
raw = cat.load_table("sandbox.raw_demo")
back = raw.scan().to_arrow()
assert back.num_rows == 3, back.num_rows
print("OK  Spark -> S3 -> Iceberg -> чтение:", back.num_rows, "строки")

# 5. Партиционированная запись (так будет устроен silver: партиции по месяцу)
schema = Schema(
    NestedField(1, "vacancy_id", LongType(), required=False),
    NestedField(2, "pub_month", StringType(), required=False),
    NestedField(3, "salary_net", DoubleType(), required=False),
)
spec = PartitionSpec(PartitionField(source_id=2, field_id=1000,
                                   transform=IdentityTransform(), name="pub_month"))
part = cat.create_table("sandbox.part_demo", schema=schema, partition_spec=spec,
                        properties={"format-version": "2"})
part.append(pa.table({
    "vacancy_id": pa.array([1, 2, 3], type=pa.int64()),
    "pub_month": pa.array(["2024-07", "2024-08", "2024-08"], type=pa.large_string()),
    "salary_net": pa.array([100.0, 200.0, 300.0], type=pa.float64()),
}))
print("OK  партиции:", [r["file_path"] for r in part.inspect.files().to_pylist()])

# 6. Тег + история снапшотов + чтение версии по имени
sid = raw.current_snapshot().snapshot_id
with raw.manage_snapshots() as ms:
    ms.create_tag(sid, "smoke")
raw = cat.load_table("sandbox.raw_demo")
tag_sid = raw.metadata.refs["smoke"].snapshot_id
print("OK  тег smoke -> снапшот", tag_sid)
print(raw.inspect.snapshots().to_pandas().to_string(index=False))
print("OK  чтение по тегу:", raw.scan(snapshot_id=tag_sid).to_arrow().num_rows, "строки")

# 7. Сколько объектов лежит в хранилище (это пойдёт в отчёт как подтверждение)
c = s3_client()
objs = c.list_objects_v2(Bucket=s.s3_bucket, Prefix="lake6/").get("Contents", [])
print(f"OK  объектов в s3://{s.s3_bucket}/lake6/: {len(objs)}")

spark.stop()
if not KEEP:
    cat.drop_table("sandbox.raw_demo")
    cat.drop_table("sandbox.part_demo")
    for o in c.list_objects_v2(Bucket=s.s3_bucket, Prefix="lake6/warehouse/sandbox/").get("Contents", []):
        c.delete_object(Bucket=s.s3_bucket, Key=o["Key"])
    print("sandbox убран (запусти с --keep, если хочешь посмотреть объекты)")
print("\nВСЁ ЗЕЛЁНОЕ — стек готов, можно строить bronze.")