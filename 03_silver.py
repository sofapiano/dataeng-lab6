"""Этап 2. SILVER: вакансии варианта 9 «Мобильная разработка».
Все преобразования выполнены в PySpark. Результат — партиционированная таблица Iceberg.

Запуск:
    python -X utf8 03_silver.py
    python -X utf8 03_silver.py --recreate
"""
from __future__ import annotations

import argparse
import time

from pyspark.sql import Window, functions as F

from src.config import REPO_ROOT, load_settings
from src.lake import (get_catalog, get_spark, iceberg_to_spark, partition_counts,
                      reset_table, spark_to_iceberg, table_stats)
from src.reporting import Transcript, money
from src.salary import GROSS_TO_NET, SALARY_MAX, SALARY_MIN
from src.schemas import (SILVER_COLUMNS, SILVER_PARTITION_SPEC, SILVER_SCHEMA,
                         SILVER_SOURCE_COLUMNS, TABLE_PROPS)
from src.variant import VARIANT_NAME_REGEX, VARIANT_NUMBER, VARIANT_ROLE, VARIANT_TITLE

BRONZE = "bronze.it_vacancies"
IDENTIFIER = "silver.vacancies"

# Контрольные числа из ДЗ3 (reference/hw3/results/salary/summary.csv)
EXPECTED = {"rows": 4176, "with_skills": 3093, "has_salary": 1492,
            "rur": 1366, "salary_valid": 1363, "working_sample": 1087, "uniq_skills": 1138}

# (id, имя флага, что ловит, что делаем с провалом)
DQ_CHECKS = [
    ("dq1_required", "обязательные поля",
     "битые строки CSV / съехавшие колонки / нераспарсенная дата", "карантин"),
    ("dq2_unique_id", "уникальность vacancy_id",
     "дубли от повторной загрузки или повторного снапшота", "карантин"),
    ("dq3_date_sane", "дата публикации в разумных границах",
     "даты из будущего и «1970» от неудачного парсинга", "карантин"),
    ("dq4_salary_range", "зарплата в диапазоне 10 000..1 000 000",
     "в источнике есть 1 ₽ и 30 000 000 ₽ — это не месячная ЗП в рублях", "флаг, salary_valid=false"),
    ("dq5_fork_order", "salary_from <= salary_to",
     "перевёрнутые вилки «от–до»", "флаг, берём нижнюю границу"),
    ("dq6_currency_gross", "RUR и корректный флаг gross",
     "смешение валют (USD/EUR/KZT — другой масштаб) и мусорный флаг НДФЛ", "флаг, в медианы не идёт"),
    ("dq7_skills_ok", "корректность списка навыков",
     "пустые элементы от ';;', дубли внутри вакансии (в ДЗ3 нашлось 147)", "флаг"),
    ("dq8_partition_sync", "pub_month соответствует published_at",
     "рассинхрон партиции и даты: строка уедет не в свой месяц", "флаг"),
]
STRUCTURAL = ["dq1_required", "dq2_unique_id", "dq3_date_sane"]


def build_silver(bronze_df):
    """Все преобразования варианта — в PySpark."""
    # 1. ОТБОР ВАРИАНТА. Правило перенесено из ДЗ3 дословно (src/variant.py):
    #    роль + мобильный маркер в названии. Регулярку НЕ «улучшаем», иначе
    #    числа разойдутся с ДЗ3 и сверка потеряет смысл.
    v = bronze_df.filter(
        (F.col("role") == F.lit(VARIANT_ROLE))
        & F.lower(F.col("name")).rlike(VARIANT_NAME_REGEX)
    )

    # 2. ПРИВЕДЕНИЕ ТИПОВ. try_cast возвращает NULL на мусоре (как TRY_CAST в DuckDB),
    #    поэтому одна битая ячейка не роняет весь расчёт.
    v = (
        v.withColumn("vacancy_id", F.expr("try_cast(vacancy_id as bigint)"))
         .withColumn("employer_id", F.expr("try_cast(employer_id as bigint)"))
         .withColumn("published_at", F.to_date(F.col("published_at"), "yyyy-MM-dd"))
         .withColumn("snapshot_date", F.to_date(F.col("snapshot_date"), "yyyy-MM-dd"))
         .withColumn("salary_from", F.expr("try_cast(salary_from as double)"))
         .withColumn("salary_to", F.expr("try_cast(salary_to as double)"))
         .withColumn("gross",
                     F.when(F.lower(F.col("gross")) == "true", F.lit(True))
                      .when(F.lower(F.col("gross")) == "false", F.lit(False))
                      .otherwise(F.lit(None).cast("boolean")))
    )
    # ИНН/ОГРН остаются строками: это идентификаторы с возможными ведущими нулями.

    # 3. НАВЫКИ: split(';') -> обрезка пробелов/табов/переводов строк -> lower ->
    #    выброс пустых -> дедупликация -> сортировка (канонический порядок, чтобы
    #    (A,B) и (B,A) были одним ключом).
    #    ВАЖНО: встроенный trim() в Spark убирает только пробелы, а strip() в ДЗ3
    #    убирал ещё \t\r\n — поэтому regexp_replace, иначе получим тихое расхождение.
    raw_parts = F.split(F.coalesce(F.col("key_skills"), F.lit("")), ";")
    cleaned = F.transform(raw_parts, lambda x: F.lower(F.regexp_replace(x, r"^\s+|\s+$", "")))
    non_empty = F.filter(cleaned, lambda x: x != F.lit(""))
    v = (v.withColumn("skills", F.sort_array(F.array_distinct(non_empty)))
          .withColumn("n_skills", F.size(F.col("skills")))
          .withColumn("n_skills_raw", F.size(non_empty)))

    # 4. ЗАРПЛАТА «на руки». Модель один в один как в ДЗ3 (src/sql/vacancy_model.sql):
    #    середина вилки, если to >= from; иначе та граница, что указана;
    #    gross -> net умножением на 0.87; валидность проверяется ПО BRUT.
    salary_brut = (
        F.when(F.col("salary_from").isNotNull() & F.col("salary_to").isNotNull()
               & (F.col("salary_to") >= F.col("salary_from")),
               (F.col("salary_from") + F.col("salary_to")) / F.lit(2.0))
         .when(F.col("salary_from").isNotNull(), F.col("salary_from"))
         .when(F.col("salary_to").isNotNull(), F.col("salary_to"))
    )
    v = v.withColumn("salary_brut", salary_brut)
    v = v.withColumn("salary_net",
                     F.col("salary_brut") * F.when(F.col("gross") == F.lit(True), F.lit(GROSS_TO_NET))
                                           .otherwise(F.lit(1.0)))
    v = (v.withColumn("has_salary", F.col("salary_brut").isNotNull())
          .withColumn("salary_valid",
                      F.coalesce(F.col("salary_brut").between(SALARY_MIN, SALARY_MAX), F.lit(False)))
          .withColumn("bounds_count",
                      F.col("salary_from").isNotNull().cast("int")
                      + F.col("salary_to").isNotNull().cast("int"))
          .withColumn("is_junior", F.col("experience").isin("Нет опыта", "От 1 года до 3 лет")))
    # salary_for_stats — единственная колонка, по которой считаются медианы:
    # NULL автоматически не попадает ни в count(), ни в median().
    v = v.withColumn("salary_for_stats",
                     F.when(F.col("salary_valid") & (F.col("currency") == F.lit("RUR")),
                            F.col("salary_net")).otherwise(F.lit(None).cast("double")))

    # 5. ПАРТИЦИЯ: месяц ПУБЛИКАЦИИ (published_at), а не snapshot_date —
    #    snapshot_date это дата сбора датасета, а не публикации вакансии.
    v = v.withColumn("pub_month", F.date_format(F.col("published_at"), "yyyy-MM"))

    # 6. ПРОВЕРКИ КАЧЕСТВА (8 штук; задание требует минимум 4).
    # ПРОВЕРКА 1 — обязательные поля. Ловит битые строки CSV и съехавшие колонки:
    # если id/название/роль/дата пусты, вакансию нельзя ни посчитать, ни разложить
    # по партициям.employer_name и sphere в список НЕ включены сознательно:
    # они пусты в 100% строк, и такая «проверка» выбросила бы весь датасет.
    v = v.withColumn("dq1_required",
                     F.col("vacancy_id").isNotNull()
                     & (F.trim(F.col("name")) != "")
                     & (F.trim(F.col("role")) != "")
                     & F.col("published_at").isNotNull())

    # ПРОВЕРКА 2 — уникальность vacancy_id. Ловит двойную загрузку и дубли:
    # один и тот же id дважды удвоил бы и частоты навыков, и вес в медиане.
    v = v.withColumn("_id_cnt", F.count(F.lit(1)).over(Window.partitionBy("vacancy_id")))
    v = v.withColumn("dq2_unique_id", F.col("_id_cnt") == 1)

    # ПРОВЕРКА 3 — дата публикации не из будущего и не «эпоха 1970».
    # Ловит ошибки парсинга и опечатки в годе: такая строка уехала бы в мусорную
    # партицию и исказила бы анализ по месяцам.
    v = v.withColumn("dq3_date_sane",
                     (F.col("published_at") <= F.current_date())
                     & (F.col("published_at") >= F.lit("2000-01-01").cast("date")))

    # ПРОВЕРКА 4 — зарплата в пределах [10 000; 1 000 000] руб./мес (по brut).
    # Ловит выбросы: в источнике есть 1 ₽, 100 ₽, 1500 ₽ и 25–30 млн ₽.
    # Строку НЕ выбрасываем: вакансия нужна для частот навыков, просто её
    # зарплата не участвует в медианах (salary_valid=false).
    v = v.withColumn("dq4_salary_range", (~F.col("has_salary")) | F.col("salary_valid"))

    # ПРОВЕРКА 5 — from <= to. Ловит перевёрнутые вилки: середина такой вилки
    # была бы бессмысленной, поэтому в модели берётся нижняя граница.
    v = v.withColumn("dq5_fork_order",
                     ~(F.col("salary_from").isNotNull() & F.col("salary_to").isNotNull())
                     | (F.col("salary_to") >= F.col("salary_from")))

    # ПРОВЕРКА 6 — валюта RUR и валидный флаг gross при наличии зарплаты.
    # Ловит смешение масштабов (USD/EUR/KZT/BYR/UZS) и мусорный флаг НДФЛ:
    # без этого медиана смешала бы рубли с валютой. Это не «ошибка данных»,
    # а другая природа вакансии — поэтому флаг, а не удаление.
    v = v.withColumn("dq6_currency_gross",
                     (~F.col("has_salary"))
                     | ((F.col("currency") == F.lit("RUR")) & F.col("gross").isNotNull()))

    # ПРОВЕРКА 7 — корректность преобразования навыков: нет пустых элементов,
    # нет дублей, n_skills совпадает с длиной списка. Ловит двойные разделители
    # ';;' и повторы навыков внутри вакансии (в ДЗ3 таких вакансий было 147):
    # дубль удвоил бы частоту навыка и породил бы пары вида (A,A).
    v = v.withColumn("dq7_skills_ok",
                     (F.size(F.col("skills")) == F.size(F.array_distinct(F.col("skills"))))
                     & (F.size(F.filter(F.col("skills"), lambda x: x == F.lit(""))) == 0)
                     & (F.col("n_skills") == F.size(F.col("skills"))))

    # ПРОВЕРКА 8 — pub_month действительно равен месяцу published_at.
    # Ловит рассинхрон партиционирования: если ключ партиции считается иначе,
    # строка физически лежит не в том месяце, и любой запрос «за август» врёт.
    v = v.withColumn("dq8_partition_sync",
                     F.col("pub_month") == F.date_format(F.col("published_at"), "yyyy-MM"))

    flags = F.array(*[F.when(~F.col(col), F.lit(col)) for col, *_ in DQ_CHECKS])
    v = v.withColumn("dq_flags", F.filter(flags, lambda x: x.isNotNull()))
    structural = F.col(STRUCTURAL[0])
    for col in STRUCTURAL[1:]:
        structural = structural & F.col(col)
    v = v.withColumn("dq_structural_ok", structural)
    return v.drop("_id_cnt")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--recreate", action="store_true")
    args = ap.parse_args()

    s = load_settings()
    out = REPO_ROOT / "reports" / "output"
    out.mkdir(parents=True, exist_ok=True)
    t0 = time.perf_counter()

    with Transcript(out / "stage2_silver.txt") as log:
        log.rule(f"ЭТАП 2. SILVER — вариант {VARIANT_NUMBER} «{VARIANT_TITLE}»")
        cat = get_catalog()
        cat.create_namespace_if_not_exists("silver")
        if cat.table_exists(IDENTIFIER) and not args.recreate:
            raise SystemExit(f"{IDENTIFIER} уже есть. Для перезапуска: --recreate")

        spark = get_spark("stage2-silver")
        bronze = cat.load_table(BRONZE)
        log.log(f"читаем {BRONZE}, колонок: {len(SILVER_SOURCE_COLUMNS)} из 23 "
                f"(description не читаем — это ~800 МБ из 808)")
        raw = iceberg_to_spark(bronze, spark, "silver_read",
                               selected_fields=SILVER_SOURCE_COLUMNS, log=log)

        v = build_silver(raw).cache()
        total = v.count()
        log.log(f"вакансий варианта: {total} (ожидали {EXPECTED['rows']})")

        # --- Отчёт о проверках качества: одним агрегатом, чтобы не гонять 8 job'ов ---
        cols = [c for c, *_ in DQ_CHECKS]
        failed = v.agg(*[F.sum(F.when(~F.col(c), 1).otherwise(0)).alias(c) for c in cols]).first()
        rows = []
        log.rule("ПРОВЕРКИ КАЧЕСТВА ДАННЫХ")
        for col, name, catches, action in DQ_CHECKS:
            rows.append([col, name, str(failed[col]), action, catches])
        log.table(["проверка", "смысл", "провалов", "действие", "какую аномалию ловит"], rows)
        with (out / "dq_report.csv").open("w", encoding="utf-8", newline="") as f:
            f.write("check_id,check_name,rows_failed,action,anomaly\n")
            for r in rows:
                f.write(",".join('"' + str(x).replace('"', '""') + '"' for x in r) + "\n")

        extra = v.agg(
            F.sum(F.col("n_skills_raw") - F.col("n_skills")).alias("dups_removed"),
            F.sum(F.when(~F.col("dq5_fork_order"), 1).otherwise(0)).alias("inverted_forks"),
            F.sum(F.when(F.col("has_salary") & (F.col("currency") != "RUR"), 1).otherwise(0)).alias("foreign"),
        ).first()
        log.log(f"дублей навыков удалено: {extra['dups_removed']}; "
                f"перевёрнутых вилок: {extra['inverted_forks']}; "
                f"вакансий в валюте: {extra['foreign']}")

        # --- Карантин: структурно битые строки в silver не пускаем ---
        bad = v.filter(~F.col("dq_structural_ok"))
        n_bad = bad.count()
        log.log(f"в карантин (проверки 1–3): {n_bad} строк")
        if n_bad:
            bad.select("vacancy_id", "name", "published_at", "dq_flags").toPandas().to_csv(
                out / "silver_quarantine.csv", index=False, encoding="utf-8")

        silver_df = v.filter(F.col("dq_structural_ok")).select(*SILVER_COLUMNS)
        table = reset_table(cat, IDENTIFIER, SILVER_SCHEMA,
                            partition_spec=SILVER_PARTITION_SPEC, properties=TABLE_PROPS)
        log.log("партиционирование:", str(table.spec()))
        spark_to_iceberg(silver_df, table, mode="append", log=log)
        v.unpersist()

        # --- Чек-пойнт: читаем таблицу обратно и сверяем воронку с ДЗ3 ---
        table = cat.load_table(IDENTIFIER)
        st = table_stats(table)
        log.log(f"в таблице: {st['rows']} строк, {st['files']} файл(ов)")
        back = iceberg_to_spark(table, spark, "silver_check", log=log)
        m = back.agg(
            F.count(F.lit(1)).alias("rows"),
            F.sum(F.when(F.size(F.col("skills")) > 0, 1).otherwise(0)).alias("with_skills"),
            F.sum(F.when(F.col("has_salary"), 1).otherwise(0)).alias("has_salary"),
            F.sum(F.when(F.col("has_salary") & (F.col("currency") == "RUR"), 1).otherwise(0)).alias("rur"),
            F.sum(F.when(F.col("salary_valid") & (F.col("currency") == "RUR"), 1).otherwise(0)).alias("salary_valid"),
        ).first()
        work = back.filter(F.col("salary_for_stats").isNotNull() & (F.size(F.col("skills")) > 0)).count()
        uniq = back.select(F.explode(F.col("skills")).alias("s")).distinct().count()
        got = {"rows": m["rows"], "with_skills": m["with_skills"], "has_salary": m["has_salary"],
               "rur": m["rur"], "salary_valid": m["salary_valid"],
               "working_sample": work, "uniq_skills": uniq}
        log.rule("СВЕРКА ВОРОНКИ С ДЗ3")
        log.table(["метрика", "получено", "ожидали", "статус"],
                  [[k, str(got[k]), str(EXPECTED[k]), "OK" if got[k] == EXPECTED[k] else "!!"]
                   for k in EXPECTED])
        with (out / "silver_control.csv").open("w", encoding="utf-8") as f:
            f.write("metric,got,expected\n")
            for k in EXPECTED:
                f.write(f"{k},{got[k]},{EXPECTED[k]}\n")

        log.rule("ПАРТИЦИИ ПО МЕСЯЦУ ПУБЛИКАЦИИ")
        parts = partition_counts(table)
        log.table(["партиция", "строк"], [[k, str(n)] for k, n in parts.items()])
        log.log(f"ГОТОВО за {time.perf_counter() - t0:.1f} c")
        spark.stop()


if __name__ == "__main__":
    main()