"""Единый источник правды для расчёта стеков навыков.
Используют и витрина (04_gold.py), и сверка с ДЗ3 (05_verify_hw3.py).
"""
from __future__ import annotations

from pyspark.sql import functions as F


def build_stacks(silver_df, log=None):
    """Разворачиваем навыки и собираем комбинации self-join'ом по vacancy_id
    с условием skill1 < skill2 < skill3 — как в src/sql/salary_analysis.sql ДЗ3.
    Навыки внутри вакансии уникальны и отсортированы, поэтому каждая комбинация
    встречается в вакансии РОВНО ОДИН раз: count(*) = число вакансий."""
    vs = (silver_df.filter(F.size(F.col("skills")) > 0)
          .select(F.col("vacancy_id"), F.col("salary_for_stats").alias("salary"),
                  F.explode(F.col("skills")).alias("skill")))
    n = vs.count()
    if log:
        log.log(f"развёрнутых (vacancy_id, skill): {n} (ожидали 17153)")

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


def aggregate_raw(stacks):
    """Агрегаты БЕЗ порога: порог применяется позже, только к выводу медианы."""
    return stacks.groupBy("k", "skill1", "skill2", "skill3").agg(
        F.count(F.lit(1)).alias("n_vacancies"),        # каждая вакансия даёт стеку ровно 1 строку
        F.count(F.col("salary")).alias("n_salary"),    # count по колонке игнорирует NULL
        F.median(F.col("salary")).alias("median_raw"), # ТОЧНАЯ медиана, как median() в DuckDB
    )