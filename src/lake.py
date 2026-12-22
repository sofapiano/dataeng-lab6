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


def _say(log, msg: str) -> None:
    """Пишем в транскрипт, если он передан, иначе просто в консоль."""
    if log is None:
        print(msg)
    else:
        log.log(msg)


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
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")  # быстрый toPandas
        .config("spark.sql.execution.arrow.pyspark.fallback.enabled", "true")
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
    """Мостик 1a: Spark пишет Parquet в локальный staging.
    parquet.block.size ограничивает буфер строковой группы — важно при 1.5 ГБ heap."""
    out = staging_dir(name)
    (
        df.coalesce(n_files).write.mode("overwrite")
        .option("compression", "snappy")
        .option("parquet.block.size", 64 * 1024 * 1024)
        .parquet(out.as_uri())
    )
    return out


def upload_and_register(table, local_dir: Path, snapshot_properties=None, log=None) -> list[str]:
    """Мостик 1b: готовые Parquet уезжают в S3 и регистрируются в таблице
    через add_files — данные НЕ переписываются, Iceberg берёт их под управление
    (читает футеры файлов и собирает статистики)."""
    s = load_settings()
    c = s3_client()
    prefix = f"{table.location()}/data"          # s3://bucket/.../table/data
    bucket, _, base_key = prefix[len("s3://"):].partition("/")
    uris: list[str] = []
    for f in sorted(local_dir.glob("*.parquet")):
        key = f"{base_key}/{f.name}"
        c.upload_file(str(f), bucket, key)
        uris.append(f"s3://{bucket}/{key}")
        _say(log, f"  загружен {f.name} ({f.stat().st_size / 1024 / 1024:.1f} МБ)")
    props = {"source": "spark-parquet", "files": str(len(uris))}
    props.update(snapshot_properties or {})
    table.add_files(uris, snapshot_properties=props)
    return uris


def iceberg_to_spark(table, spark, name: str, selected_fields=None, snapshot_id=None, log=None):
    """Мостик 2: читаем таблицу через PyIceberg батчами и кладём в staging,
    Spark читает уже локальный Parquet. В память никогда не попадает весь
    датасет, а description не читается вовсе, если её нет в selected_fields."""
    kwargs = {}
    if selected_fields:
        kwargs["selected_fields"] = tuple(selected_fields)
    if snapshot_id is not None:
        kwargs["snapshot_id"] = snapshot_id

    out = staging_dir(name)
    reader = table.scan(**kwargs).to_arrow_batch_reader()
    n, i = 0, -1
    for i, batch in enumerate(reader):
        pq.write_table(pa.Table.from_batches([batch]), out / f"part-{i:05d}.parquet", compression="snappy")
        n += batch.num_rows
    _say(log, f"  из Iceberg прочитано {n} строк в {i + 1} файл(ов)")
    return spark.read.parquet(out.as_uri())


def arrow_from_spark(df, table) -> pa.Table:
    """Spark DataFrame -> Arrow по ЯВНОЙ схеме таблицы Iceberg.
    Явная схема важна: без неё pyarrow угадывает типы, и, например, колонка
    из одних пустых списков превращается в list<null> и не приводится к list<string>."""
    schema = table.schema().as_arrow()
    pdf = df.toPandas()
    for field in schema:
        if pa.types.is_large_list(field.type) or pa.types.is_list(field.type):
            # numpy-массивы из Spark превращаем в обычные списки
            pdf[field.name] = pdf[field.name].map(lambda x: None if x is None else list(x))
    return pa.Table.from_pandas(pdf, schema=schema, preserve_index=False)


def spark_to_iceberg(df, table, mode: str = "append", log=None):
    """Мостик 3: маленькие результаты (silver/gold) отдаём PyIceberg'у."""
    arrow = arrow_from_spark(df, table)
    if mode == "append":
        table.append(arrow)
    elif mode == "overwrite":
        table.overwrite(arrow)
    else:
        raise ValueError(mode)
    _say(log, f"  записано {arrow.num_rows} строк, снапшот {table.current_snapshot().snapshot_id}")


def delete_s3_prefix(prefix_uri: str) -> int:
    """Удаляет все объекты под s3://bucket/key — нужно для --recreate."""
    c = s3_client()
    bucket, _, key = prefix_uri[len("s3://"):].partition("/")
    total, token = 0, None
    while True:
        kw = {"Bucket": bucket, "Prefix": key}
        if token:
            kw["ContinuationToken"] = token
        resp = c.list_objects_v2(**kw)
        objs = resp.get("Contents", [])
        if objs:
            c.delete_objects(Bucket=bucket, Delete={"Objects": [{"Key": o["Key"]} for o in objs]})
            total += len(objs)
        if resp.get("IsTruncated"):
            token = resp.get("NextContinuationToken")
        else:
            return total


def reset_table(catalog, identifier, schema, partition_spec=None, properties=None):
    """Создаёт таблицу; если она есть — удаляет запись в каталоге и объекты в S3,
    затем создаёт заново. Нужен для повторяемых запусков (--recreate)."""
    if catalog.table_exists(identifier):
        old = catalog.load_table(identifier)
        location = old.location()
        catalog.drop_table(identifier)
        delete_s3_prefix(location)
    kwargs = {"properties": properties or {"format-version": "2"}}
    if partition_spec is not None:
        kwargs["partition_spec"] = partition_spec
    return catalog.create_table(identifier, schema=schema, **kwargs)


def table_stats(table) -> dict:
    """Строки/файлы/байты берём из МАНИФЕСТОВ Iceberg, а не сканированием данных:
    это бесплатно и точно (record_count записан при коммите)."""
    files = table.inspect.files().to_pylist()
    return {
        "rows": sum(f["record_count"] for f in files),
        "files": len(files),
        "bytes": sum(f["file_size_in_bytes"] for f in files),
    }


def partition_counts(table) -> dict[str, int]:
    """Сколько строк в каждой партиции — по путям файлов (Hive-style: pub_month=2024-08)."""
    out: dict[str, int] = {}
    for f in table.inspect.files().to_pylist():
        parts = [seg for seg in f["file_path"].split("/") if "=" in seg]
        key = "/".join(parts) or "(без партиций)"
        out[key] = out.get(key, 0) + f["record_count"]
    return dict(sorted(out.items()))