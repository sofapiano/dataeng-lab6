"""Сверка витрины с ДЗ3 и присвоение версии имени (тег hw3).

Сверяем два независимых набора эталонов:
  * частоты n_vacancies — reference/hw3/results/duckdb/skills_k{1,2,3}.csv (ВСЕ ключи);
  * n_salary и медиану — reference/hw3/results/salary/*_effects.csv.
ВАЖНО: эталоны ДЗ3 содержат только ключи, прошедшие СВОИ пороги
(навыки n_sal>=30, пары n>=30, тройки n>=20). Поэтому множества ключей
сравниваем, применяя к нашим данным ТОТ ЖЕ порог, что был в ДЗ3.

Запуск: python -X utf8 05_verify_hw3.py
"""
from __future__ import annotations

import argparse
import time

from pyspark.sql import Window, functions as F

from src.config import REPO_ROOT, load_settings
from src.lake import get_catalog, get_spark, iceberg_to_spark
from src.reporting import Transcript, money
from src.stacks import aggregate_raw, build_stacks

SILVER = "silver.vacancies"
GOLD = "gold.skill_stack_salary"
KEYS = ["skill1", "skill2", "skill3"]
MED_TOL = 0.51          # в ДЗ3 медианы выгружались как round(med, 0)
REF = REPO_ROOT / "reference" / "hw3" / "results"

# k: (порог ДЗ3, файл эталона зарплат, колонка n, колонка медианы)
SALARY_REF = {
    1: (30, "skill_effects.csv", "n_sal", "med_sal"),
    2: (30, "pair_effects.csv", "n", "med_combo"),
    3: (20, "triple_effects.csv", "n", "med_combo"),
}


def read_csv(spark, path):
    return (spark.read.option("header", True).option("inferSchema", True)
            .option("encoding", "UTF-8").csv(path.as_uri()))


def normalize_keys(df, k):
    """Приводим эталон к нашим ключам: отсутствующие skill2/skill3 = пустая строка."""
    for i in (2, 3):
        if f"skill{i}" not in df.columns:
            df = df.withColumn(f"skill{i}", F.lit(""))
    if k == 1:
        df = df.withColumnRenamed("skill", "skill1")
    return df


def diff_counts(ours, ref, keys, compare):
    """FULL OUTER JOIN: что только у нас, что только в эталоне, где значения разошлись."""
    j = ours.alias("o").join(ref.alias("r"), keys, "full_outer")
    only_o = j.filter(F.col("r." + compare[0][1]).isNull()).count()
    only_r = j.filter(F.col("o." + compare[0][0]).isNull()).count()
    both = j.filter(F.col("o." + compare[0][0]).isNotNull()
                    & F.col("r." + compare[0][1]).isNotNull())
    bad = {}
    for ours_col, ref_col, tol in compare:
        cond = (F.abs(F.col("o." + ours_col) - F.col("r." + ref_col)) > tol) if tol else \
               (F.col("o." + ours_col) != F.col("r." + ref_col))
        bad[ours_col] = both.filter(cond).count()
    return only_o, only_r, bad, both


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--tag", default="hw3")
    args = ap.parse_args()

    out = REPO_ROOT / "reports" / "output"
    out.mkdir(parents=True, exist_ok=True)
    t0 = time.perf_counter()
    summary = []

    with Transcript(out / "stage4_verify_hw3.txt") as log:
        log.rule("ЭТАП 4. СВЕРКА С ДЗ №3 (вариант 9)")
        cat = get_catalog()
        spark = get_spark("stage4-verify")

        silver = cat.load_table(SILVER)
        df = iceberg_to_spark(silver, spark, "verify_read",
                              selected_fields=("vacancy_id", "skills", "salary_for_stats"), log=log)
        ours = aggregate_raw(build_stacks(df, log)).cache()
        log.log(f"пересчитано ключей: {ours.count()} (ожидали 88658)")

        # --- A. ЧАСТОТЫ: сверяем ВСЕ ключи с этапом 3 ДЗ3 ---
        log.rule("A. ЧАСТОТЫ СТЕКОВ (все ключи, FULL OUTER JOIN)")
        rows = []
        for k in (1, 2, 3):
            ref = (read_csv(spark, REF / "duckdb" / f"skills_k{k}.csv")
                   .withColumnRenamed("count", "n_ref"))
            ref = normalize_keys(ref, k).select(*KEYS, "n_ref")
            o = ours.filter(F.col("k") == k).select(*KEYS, "n_vacancies")
            only_o, only_r, bad, _ = diff_counts(o, ref, KEYS, [("n_vacancies", "n_ref", None)])
            rows.append([str(k), str(only_o), str(only_r), str(bad["n_vacancies"]),
                         "OK" if only_o == only_r == bad["n_vacancies"] == 0 else "!!"])
        log.table(["k", "только у нас", "только в ДЗ3", "расхождений частот", "статус"], rows)
        summary += [("freq", f"k={r[0]}", r[1], r[2], r[3], r[4]) for r in rows]

        # --- B. ЗАРПЛАТНЫЕ СТАТИСТИКИ: n и медиана по эталонным порогам ---
        log.rule("B. ЗАРПЛАТА: n и медиана (пороги ДЗ3: 30/30/20)")
        rows = []
        for k, (thr, fname, ncol, mcol) in SALARY_REF.items():
            ref = normalize_keys(read_csv(spark, REF / "salary" / fname), k)
            extra = ["n_all"] if k == 1 else []
            ref = ref.select(*KEYS, F.col(ncol).alias("n_ref"),
                             F.col(mcol).alias("med_ref"),
                             *[F.col(c).alias(c + "_ref") for c in extra])
            o = (ours.filter((F.col("k") == k) & (F.col("n_salary") >= F.lit(thr)))
                 .select(*KEYS, "n_vacancies", "n_salary", "median_raw"))
            cmp = [("n_salary", "n_ref", None), ("median_raw", "med_ref", MED_TOL)]
            if k == 1:
                cmp.append(("n_vacancies", "n_all_ref", None))
            only_o, only_r, bad, both = diff_counts(o, ref, KEYS, cmp)
            n_ref_rows = ref.count()
            lost = ref.filter(F.col("n_ref") < 30).count()
            rows.append([str(k), str(thr), str(n_ref_rows), str(only_o), str(only_r),
                         str(bad["n_salary"]), str(bad["median_raw"]), str(lost),
                         "OK" if only_o == only_r == sum(bad.values()) == 0 else "!!"])
            if sum(bad.values()) or only_o or only_r:
                both.filter(F.col("o.n_salary") != F.col("r.n_ref")).limit(20) \
                    .toPandas().to_csv(out / f"verify_mismatch_k{k}.csv", index=False, encoding="utf-8")
        log.table(["k", "порог ДЗ3", "строк в эталоне", "только у нас", "только в ДЗ3",
                   "расх. n", "расх. медианы", "из них n<30", "статус"], rows)
        summary += [("salary", f"k={r[0]}", r[3], r[4], f"{r[5]}/{r[6]}", r[8]) for r in rows]
        log.log("Пояснение: 'из них n<30' — сколько ключей эталона НЕ получат медиану")
        log.log("по новому правилу ДЗ6 (порог 30). Для троек это 62 из 105 — порог в ДЗ3 был 20.")

        # --- C. Прибавка (delta) — как сортировались топы в ДЗ3 ---
        log.rule("C. ПРИБАВКА (delta) — как сортировались топы в ДЗ3")
        # ВНИМАНИЕ: в ДЗ3 у delta ДВА разных смысла, и эталоны устроены по-разному:
        #   k=1   — delta = медиана навыка − медиана ВСЕЙ рабочей выборки (salary_baseline),
        #           колонки base_skill в skill_effects.csv НЕТ;
        #   k=2,3 — delta = медиана стека − медиана его базового (самого частого) навыка,
        #           колонки base_skill / n_base / med_base в *_effects.csv есть.
        baseline = df.agg(F.median(F.col("salary_for_stats")).alias("med_all"),
                          F.count(F.col("salary_for_stats")).alias("n_all")).first()
        med_all, n_all_sal = baseline["med_all"], baseline["n_all"]
        log.log(f"база для одиночных навыков: вся рабочая выборка — {n_all_sal} вакансий, "
                f"медиана {money(med_all)} (в ДЗ3: 1363 и 170 000)")

        skill_pop = (ours.filter(F.col("k") == 1)
                     .select(F.col("skill1").alias("skill"),
                             F.col("n_vacancies").alias("n_all"),
                             F.col("n_salary").alias("n_sal"),
                             F.col("median_raw").alias("med_sal")))

        for k in (1, 2, 3):
            if k == 1:
                # база — не другой навык, а вся выборка
                base = (ours.filter(F.col("k") == 1)
                        .select(*KEYS, "n_salary", "median_raw",
                                F.col("skill1").alias("base_skill"),
                                F.lit(n_all_sal).cast("long").alias("n_base"),
                                F.lit(med_all).cast("double").alias("med_base"),
                                (F.col("median_raw") - F.lit(med_all)).alias("delta")))
            else:
                sub = ours.filter(F.col("k") == k)
                members = F.array(*[F.col(f"skill{i}") for i in range(1, k + 1)])
                ex = sub.select(*KEYS, "n_salary", "median_raw", F.explode(members).alias("member"))
                j = ex.join(skill_pop, F.col("member") == F.col("skill"))
                # базовый навык = самый частый участник стека; при равенстве — по имени
                w = Window.partitionBy(*KEYS).orderBy(F.col("n_all").desc(), F.col("member").asc())
                base = (j.withColumn("rn", F.row_number().over(w)).filter(F.col("rn") == 1)
                        .select(*KEYS, "n_salary", "median_raw",
                                F.col("member").alias("base_skill"),
                                F.col("n_sal").alias("n_base"),
                                F.col("med_sal").alias("med_base"),
                                (F.col("median_raw") - F.col("med_sal")).alias("delta")))

            ref = normalize_keys(read_csv(spark, REF / "salary" / SALARY_REF[k][1]), k)
            jb = base.alias("o").join(ref.alias("r"), KEYS)
            bad_delta = jb.filter(F.abs(F.col("o.delta") - F.col("r.delta")) > MED_TOL).count()
            if k == 1:
                # сверяем базу с колонкой med_all (base_skill в эталоне отсутствует)
                bad_base = jb.filter(F.abs(F.col("o.med_base") - F.col("r.med_all")) > MED_TOL).count()
                base_note = "med_all"
            else:
                bad_base = jb.filter(F.col("o.base_skill") != F.col("r.base_skill")).count()
                base_note = "base_skill"
            log.log(f"k={k}: расхождений {base_note}={bad_base}, delta={bad_delta} (ожидали 0/0)")
            summary.append(("delta", f"k={k}", str(bad_base), str(bad_delta), "",
                            "OK" if bad_base == bad_delta == 0 else "!!"))

            top = base.orderBy(F.col("delta").desc(), *KEYS).limit(10)
            title = "к медиане выборки" if k == 1 else "к базовому навыку"
            log.log(f"\nk={k}: топ-10 по прибавке {title}")
            log.table(["стек", "n c ЗП", "медиана", "база", "медиана базы", "прибавка"],
                      [[" + ".join([row[f"skill{i}"] for i in range(1, k + 1)]),
                        str(row["n_salary"]), money(row["median_raw"]),
                        row["base_skill"] if k > 1 else "(вся выборка)",
                        money(row["med_base"]), money(row["delta"])] for row in top.collect()])
            top.toPandas().to_csv(out / f"verify_top10_delta_k{k}.csv", index=False, encoding="utf-8")

        # --- D. Содержимое таблицы gold совпадает с пересчётом ---
        log.rule("D. ТАБЛИЦА GOLD vs ПЕРЕСЧЁТ")
        gold_tbl = cat.load_table(GOLD)
        gold = iceberg_to_spark(gold_tbl, spark, "gold_check", log=log)
        only_o, only_r, bad, _ = diff_counts(
            gold.select(*KEYS, "k", "n_vacancies", "n_salary"),
            ours.select(*KEYS, "k", "n_vacancies", "n_salary"),
            KEYS + ["k"], [("n_vacancies", "n_vacancies", None), ("n_salary", "n_salary", None)])
        log.log(f"только в таблице: {only_o}, только в пересчёте: {only_r}, расхождений: {bad}")
        pub = gold.groupBy("k").agg(
            F.sum(F.when(F.col("median_salary").isNotNull(), 1).otherwise(0)).alias("published")
        ).orderBy("k").collect()
        log.table(["k", "медиан выведено (порог 30)"], [[str(r["k"]), str(r["published"])] for r in pub])

        # --- E. Присваиваем версии имя ---
        log.rule("E. ТЕГ ВЕРСИИ")
        sid = gold_tbl.current_snapshot().snapshot_id
        if args.tag in gold_tbl.metadata.refs:
            log.log(f"тег {args.tag} уже есть — не пересоздаём")
        else:
            with gold_tbl.manage_snapshots() as ms:
                ms.create_tag(sid, args.tag)
            log.log(f"тег {args.tag} -> снапшот {sid}")
        gold_tbl = cat.load_table(GOLD)
        for name, ref_ in gold_tbl.metadata.refs.items():
            log.log(f"  {name}: snapshot_id={ref_.snapshot_id}, тип={getattr(ref_, 'snapshot_ref_type', '?')}")

        with (out / "verify_summary.csv").open("w", encoding="utf-8") as f:
            f.write("block,scope,only_ours,only_ref,mismatches,status\n")
            for r in summary:
                f.write(",".join(str(x) for x in r) + "\n")
        log.log(f"\nГОТОВО за {time.perf_counter() - t0:.1f} c")
        ours.unpersist()
        spark.stop()


if __name__ == "__main__":
    main()