"""Этап 1. BRONZE: все ИТ-вакансии из CSV -> таблица Iceberg.
Требования задания: формат Parquet, ВСЕ колонки строковые (типизация будет в silver).

Запуск:
    python -X utf8 02_bronze.py
    python -X utf8 02_bronze.py --recreate   # пересоздать таблицу с нуля
"""
from __future__ import annotations

import argparse
import time
from datetime import datetime, timezone

from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from src.config import REPO_ROOT, load_settings
from src.lake import (ensure_bucket, get_catalog, get_spark, reset_table,
                      spark_to_parquet, table_stats, upload_and_register)
from src.reporting import Transcript, human
from src.schemas import BRONZE_COLUMNS, BRONZE_SCHEMA, TABLE_PROPS

IDENTIFIER = "bronze.it_vacancies"
EXPECTED_ROWS = 229_388      # из профилирования источника в ДЗ3 (reference/hw3/eda/stage0_report.txt)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--recreate", action="store_true")
    args = ap.parse_args()

    s = load_settings()
    out = REPO_ROOT / "reports" / "output"
    out.mkdir(parents=True, exist_ok=True)
    t0 = time.perf_counter()

    with Transcript(out / "stage1_bronze.txt") as log:
        log.rule("ЭТАП 1. BRONZE — сырой слой (Parquet, все колонки строковые)")
        log.log("источник:", s.input_csv)
        log.log("таблица: ", IDENTIFIER, "| warehouse:", s.warehouse)

        ensure_bucket()
        cat = get_catalog()
        cat.create_namespace_if_not_exists("bronze")
        if cat.table_exists(IDENTIFIER) and not args.recreate:
            raise SystemExit(f"{IDENTIFIER} уже есть. Для перезапуска: --recreate")

        table = reset_table(cat, IDENTIFIER, BRONZE_SCHEMA, properties=TABLE_PROPS)
        log.log("location:", table.location())

        spark = get_spark("stage1-bronze")
        schema = StructType([StructField(c, StringType(), True) for c in BRONZE_COLUMNS])
        df = (
            spark.read
            .option("header", True)
            .option("enforceSchema", False)   # сверить имена колонок с заголовком файла
            .option("sep", ",")
            .option("quote", '"')
            .option("escape", '"')            # кавычки в файле удваиваются — как читал DuckDB в ДЗ3
            .option("encoding", "UTF-8")
            .option("mode", "PERMISSIVE")
            .option("ignoreLeadingWhiteSpace", False)   # сырьё не «причёсываем»
            .option("ignoreTrailingWhiteSpace", False)
            .schema(schema)
            .csv(s.input_csv)                 # multiLine не нужен: в ДЗ3 проверено, что \n ровно rows+1
        )

        n = df.count()
        bad_id = df.filter(F.col("vacancy_id").isNull() | (F.trim(F.col("vacancy_id")) == "")).count()
        log.log(f"прочитано строк: {n} (ожидали {EXPECTED_ROWS})")
        log.log(f"строк с пустым vacancy_id: {bad_id} (ожидали 0)")
        assert n == EXPECTED_ROWS, "число строк разошлось с профилированием источника"
        assert bad_id == 0

        staging = spark_to_parquet(df, "bronze", n_files=6)
        files = sorted(staging.glob("*.parquet"))
        log.log(f"staging: {len(files)} файл(ов), {human(sum(f.stat().st_size for f in files))}")

        upload_and_register(
            table, staging,
            snapshot_properties={
                "source-file": "it_vacancies_2024.csv",
                "source-rows": str(n),
                "loaded-at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                "stage": "bronze",
            },
            log=log,
        )

        table = cat.load_table(IDENTIFIER)
        st = table_stats(table)
        log.log(f"в таблице: {st['rows']} строк, {st['files']} файл(ов), {human(st['bytes'])}")
        assert st["rows"] == EXPECTED_ROWS

        types = sorted({str(f.field_type) for f in table.schema().fields})
        log.log("типы колонок в схеме Iceberg:", types, "(по заданию должно быть только string)")
        assert types == ["string"]

        snap = table.inspect.snapshots().to_pylist()[-1]
        log.log(f"снапшот {snap['snapshot_id']}, операция {snap['operation']}")
        log.log(f"ГОТОВО за {time.perf_counter() - t0:.1f} c")
        spark.stop()


if __name__ == "__main__":
    main()