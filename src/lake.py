"""Инфраструктура лейкхауса: каталог, Spark и три мостика Spark <-> Iceberg.

Разделение обязанностей:
  * PyIceberg — владеет таблицами (метаданные, снапшоты, теги, запись);
  * PySpark   — все вычисления;
  * boto3     — загрузка готовых Parquet-файлов в RustFS.
Spark НЕ ходит в S3 сам: не нужны hadoop-aws и AWS-jar (экономия памяти).
"""
from __future__ import annotations

import shutil
from pathlib import Path

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
from botocore.config import Config
from pyiceberg.catalog import load_catalog

from src.config import REPO_ROOT, load_settings, prepare_env


def s3_client():
    s = load_settings()
    return boto3.client(
        "s3",
        endpoint_url=s.s3_endpoint,
        aws_access_key_id=s.s3_access_key,
        aws_secret_access_key=s.s3_secret_key,
        region_name=s.s3_region,
        # path-style обязателен для локального S3: http://host:9000/bucket/key
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
    )


def ensure_bucket() -> None:
    s = load_settings()
    c = s3_client()
    existing = [b["Name"] for b in c.list_buckets().get("Buckets", [])]
    if s.s3_bucket not in existing:
        c.create_bucket(Bucket=s.s3_bucket)
        print(f"Создан бакет {s.s3_bucket}")
    else:
        print(f"Бакет {s.s3_bucket} уже есть")


def get_catalog():
    """SQLite-каталог + warehouse в S3. Все пути — s3://, поэтому
    виндовые баги PyIceberg с file:///D:/... нас не касаются."""
    s = load_settings()
    return load_catalog(
        s.catalog_name,
        **{"type": "sql", "uri": s.catalog_uri, "warehouse": s.warehouse, **s.s3_props()},
    )


def get_spark(app_name: str = "dz6"):
    s = load_settings()
    prepare_env(s)                      # ДО импорта pyspark и старта JVM
    from pyspark.sql import SparkSession

    return (
        SparkSession.builder.master(s.spark_master)
        .appName(app_name)
        .config("spark.sql.shuffle.partitions", str(s.spark_shuffle_partitions))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.ansi.enabled", "false")          # cast мусора -> NULL, как TRY_CAST в ДЗ3
        .config("spark.sql.parquet.columnarReaderBatchSize", "1024")  # меньше памяти на батч
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.hadoop.mapreduce.fileoutputcommitter.marksuccessfuljobs", "false")
        .config("spark.driver.host", "127.0.0.1")
        .getOrCreate()
    )


def staging_dir(name: str) -> Path:
    p = REPO_ROOT / "data" / "staging" / name
    if p.exists():
        shutil.rmtree(p)
    p.mkdir(parents=True, exist_ok=True)
    return p


def spark_to_parquet(df, name: str, n_files: int = 4) -> Path:
    """Мостик 1a: Spark пишет Parquet в локальный staging."""
    out = staging_dir(name)
    df.coalesce(n_files).write.mode("overwrite").option("compression", "snappy").parquet(out.as_uri())
    return out


def upload_and_register(table, local_dir: Path) -> list[str]:
    """Мостик 1b: готовые Parquet уезжают в S3 и регистрируются в таблице
    через add_files — данные НЕ переписываются, Iceberg просто берёт их
    под управление (собирает статистики из футеров файлов)."""
    s = load_settings()
    c = s3_client()
    prefix = f"{table.location()}/data"          # s3://bucket/.../table/data
    bucket, _, base_key = prefix[len("s3://"):].partition("/")
    uris: list[str] = []
    for f in sorted(local_dir.glob("*.parquet")):
        key = f"{base_key}/{f.name}"
        c.upload_file(str(f), bucket, key)
        uris.append(f"s3://{bucket}/{key}")
        print(f"  загружен {f.name} ({f.stat().st_size / 1024 / 1024:.1f} МБ)")
    table.add_files(uris, snapshot_properties={"source": "spark-parquet", "files": str(len(uris))})
    return uris


def iceberg_to_spark(table, spark, name: str, selected_fields=None, snapshot_id=None):
    """Мостик 2: читаем таблицу через PyIceberg батчами и кладём в staging,
    Spark читает уже локальный Parquet. Так в память никогда не попадает
    весь датасет, а колонка description (главные 800 МБ) вообще не читается,
    если её нет в selected_fields."""
    kwargs = {}
    if selected_fields:
        kwargs["selected_fields"] = tuple(selected_fields)
    if snapshot_id is not None:
        kwargs["snapshot_id"] = snapshot_id

    out = staging_dir(name)
    reader = table.scan(**kwargs).to_arrow_batch_reader()
    n = 0
    for i, batch in enumerate(reader):
        pq.write_table(pa.Table.from_batches([batch]), out / f"part-{i:05d}.parquet", compression="snappy")
        n += batch.num_rows
    print(f"  из Iceberg прочитано {n} строк в {i + 1} файл(ов)")
    return spark.read.parquet(out.as_uri())


def spark_to_iceberg(df, table, mode: str = "append"):
    """Мостик 3: маленькие результаты (silver/gold) отдаём PyIceberg'у.
    Приводим Arrow-типы к канонным типам схемы таблицы (large_string и т.п.)."""
    arrow = pa.Table.from_pandas(df.toPandas(), preserve_index=False)
    arrow = arrow.cast(table.schema().as_arrow())
    if mode == "append":
        table.append(arrow)
    elif mode == "overwrite":
        table.overwrite(arrow)
    else:
        raise ValueError(mode)
    print(f"  записано {arrow.num_rows} строк, снапшот {table.current_snapshot().snapshot_id}")