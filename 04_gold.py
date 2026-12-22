"""Этап 3. GOLD: стеки навыков (1, 2, 3) — число вакансий и медианная зарплата.
Все расчёты в PySpark. Порог вывода медианы задаётся --min-n (30 для версии hw3,
10 для второй версии на этапе 5).

Запуск:
    python -X utf8 04_gold.py                 # порог из конфига (30)
    python -X utf8 04_gold.py --min-n 10      # вторая версия витрины
    python -X utf8 04_gold.py --recreate
"""
from __future__ import annotations

import argparse
import time

from pyspark.sql import functions as F

from src.config import REPO_ROOT, load_settings
from src.lake import (get_catalog, get_spark, iceberg_to_spark, reset_table,
                      spark_to_iceberg, table_stats)
from src.reporting import Transcript, money
from src.schemas import GOLD_COLUMNS, GOLD_SCHEMA, TABLE_PROPS
from src.variant import VARIANT_NUMBER

SILVER = "silver.vacancies"
IDENTIFIER = "gold.skill_stack_salary"

# Из reference/hw3/results/duckdb/summary.csv и salary/summary.csv:
# k: (уникальных ключей, всего вхождений, ключей с валидной зарплатой)
EXPECTED = {1: (1138, 17153, 625), 2: (14089, 55642, 6926), 3: (73431, 153808, 34222)}


def build_stacks(silver_df, log):
    """Разворачиваем навыки и собираем комбинации self-join'ом по vacancy_id
    с условием skill1 < skill2 < skill3 — ровно как в src/sql/salary_analysis.sql.
    Навыки внутри вакансии уникальны и отсортированы, поэтому каждая пара/тройка
    встречается в вакансии РОВНО ОДИН раз: count(*) = число вакансий."""
    vs = (silver_df.filter(F.size(F.col("skills")) > 0)
          .select(F.col("vacancy_id"), F.col("salary_for_stats").alias("salary"),
                  F.explode(F.col("skills")).alias("skill")))
    log.log(f"развёрнутых (vacancy_id, skill): {vs.count()} (ожидали 17153)")

    a, b, c = vs.alias("a"), vs.alias("b"), vs.alias("c")
    pairs = (a.join(b, (F.col("a.vacancy_id") == F.col("b.vacancy_id"))
                    & (F.col("a.skill") < F.col("b.skill")))
             .select(F.col("a.vacancy_id").alias("vacancy_id"),
                     F.col("a.salary").alias("salary"),
                     F.col("a.skill").alias("skill1"),
                     F.col("b.skill").alias("skill2")))
    p = pairs.alias("p")
    triples = (p.join(c, (F.col("p.vacancy_id") == F.col("c.vacancy_id"))
                      & (F.col("p.skill2") < F.col("c.skill")))
               .select(F.col("p.vacancy_id").alias("vacancy_id"),
                       F.col("p.salary").alias("salary"),
                       F.col("p.skill1"), F.col("p.skill2"),
                       F.col("c.skill").alias("skill3")))

    k1 = vs.select(F.lit(1).alias("k"), "vacancy_id", "salary",
                   F.col("skill").alias("skill1"), F.lit("").alias("skill2"), F.lit("").alias("skill3"))
    k2 = pairs.select(F.lit(2).alias("k"), "vacancy_id", "salary", "skill1", "skill2",
                      F.lit("").alias("skill3"))
    k3 = triples.select(F.lit(3).alias("k"), "vacancy_id", "salary", "skill1", "skill2", "skill3")
    return k1.unionByName(k2).unionByName(k3)


def main() -> None:
    s = load_settings()
    ap = argparse.ArgumentParser()
    ap.add_argument("--min-n", type=int, default=s.min_n_v1)
    ap.add_argument("--recreate", action="store_true")
    args = ap.parse_args()
    min_n = args.min_n

    out = REPO_ROOT / "reports" / "output"
    out.mkdir(parents=True, exist_ok=True)
    t0 = time.perf_counter()

    with Transcript(out / f"stage3_gold_min{min_n}.txt") as log:
        log.rule(f"ЭТАП 3. GOLD — витрина стеков, порог медианы n >= {min_n}")
        cat = get_catalog()
        cat.create_namespace_if_not_exists("gold")
        spark = get_spark("stage3-gold")

        silver = cat.load_table(SILVER)
        df = iceberg_to_spark(silver, spark, "gold_read",
                              selected_fields=("vacancy_id", "skills", "salary_for_stats"), log=log)
        stacks = build_stacks(df, log)

        agg = stacks.groupBy("k", "skill1", "skill2", "skill3").agg(
            F.count(F.lit(1)).alias("n_vacancies"),      # каждая вакансия даёт стеку ровно 1 строку
            F.count(F.col("salary")).alias("n_salary"),  # count по колонке игнорирует NULL
            F.median(F.col("salary")).alias("median_raw"),  # ТОЧНАЯ медиана (при чётном n — среднее двух средних)
        )
        gold = (agg
                .withColumn("median_salary",
                            F.when(F.col("n_salary") >= F.lit(min_n), F.col("median_raw"))
                             .otherwise(F.lit(None).cast("double")))
                .withColumn("stack",
                            F.when(F.col("k") == 1, F.col("skill1"))
                             .when(F.col("k") == 2, F.concat_ws(" + ", F.col("skill1"), F.col("skill2")))
                             .otherwise(F.concat_ws(" + ", F.col("skill1"), F.col("skill2"), F.col("skill3"))))
                .withColumn("min_n_threshold", F.lit(min_n))
                .withColumn("variant_number", F.lit(VARIANT_NUMBER))
                .select(*GOLD_COLUMNS)).cache()

        log.rule("КОНТРОЛЬНЫЕ ЧИСЛА ПО РАЗРЕЗАМ")
        rows = []
        for k, (keys, occ, with_sal) in EXPECTED.items():
            st = gold.filter(F.col("k") == k).agg(
                F.count(F.lit(1)).alias("keys"),
                F.sum(F.col("n_vacancies")).alias("occ"),
                F.sum(F.when(F.col("n_salary") > 0, 1).otherwise(0)).alias("with_sal"),
                F.sum(F.when(F.col("median_salary").isNotNull(), 1).otherwise(0)).alias("published"),
            ).first()
            rows.append([str(k), f"{st['keys']} / {keys}", f"{st['occ']} / {occ}",
                         f"{st['with_sal']} / {with_sal}", str(st["published"]),
                         "OK" if (st["keys"], st["occ"]) == (keys, occ) else "!!"])
            assert (st["keys"], st["occ"]) == (keys, occ), f"разрез k={k} разошёлся с ДЗ3"
        log.table(["k", "ключей got/exp", "вхождений got/exp", "с ЗП got/exp", "медиан выведено", "статус"], rows)

        total = gold.count()
        log.log(f"всего строк в витрине: {total} (ожидали 88658)")

        if cat.table_exists(IDENTIFIER) and args.recreate:
            table = reset_table(cat, IDENTIFIER, GOLD_SCHEMA, properties=TABLE_PROPS)
        elif cat.table_exists(IDENTIFIER):
            table = cat.load_table(IDENTIFIER)
        else:
            table = cat.create_table(IDENTIFIER, schema=GOLD_SCHEMA, properties=TABLE_PROPS)
        mode = "overwrite" if table.current_snapshot() is not None else "append"
        log.log(f"режим записи: {mode}")
        spark_to_iceberg(gold, table, mode=mode, log=log)

        table = cat.load_table(IDENTIFIER)
        log.log("статистика таблицы:", table_stats(table))

        log.rule("ТОП-10 В КАЖДОМ РАЗРЕЗЕ (по числу вакансий и по медиане)")
        for k in (1, 2, 3):
            sub = gold.filter(F.col("k") == k)
            by_n = sub.orderBy(F.col("n_vacancies").desc(), F.col("stack")).limit(10)
            by_med = (sub.filter(F.col("median_salary").isNotNull())
                      .orderBy(F.col("median_salary").desc(), F.col("stack")).limit(10))
            for title, d in ((f"k={k}: топ-10 по числу вакансий", by_n),
                             (f"k={k}: топ-10 по медиане (порог {min_n})", by_med)):
                log.log("\n" + title)
                log.table(["стек", "вакансий", "с ЗП", "медиана"],
                          [[r["stack"], str(r["n_vacancies"]), str(r["n_salary"]),
                            money(r["median_salary"])] for r in d.collect()])
            by_n.toPandas().to_csv(out / f"gold_top10_k{k}_by_count_min{min_n}.csv",
                                   index=False, encoding="utf-8")
        gold.unpersist()
        log.log(f"ГОТОВО за {time.perf_counter() - t0:.1f} c")
        spark.stop()


if __name__ == "__main__":
    main()