"""История снапшотов, чтение прежней версии по тегу hw3, сравнение версий.
Плюс подтверждения для усложнения S3: список объектов хранилища.

Запускать ПОСЛЕ: python -X utf8 04_gold.py --min-n 10
"""
from __future__ import annotations

import time

from pyspark.sql import functions as F

from src.config import REPO_ROOT, load_settings
from src.lake import get_catalog, get_spark, iceberg_to_spark, s3_client
from src.reporting import Transcript, human, money

GOLD = "gold.skill_stack_salary"
KEYS = ["k", "skill1", "skill2", "skill3"]


def main() -> None:
    s = load_settings()
    out = REPO_ROOT / "reports" / "output"
    out.mkdir(parents=True, exist_ok=True)
    t0 = time.perf_counter()

    with Transcript(out / "stage5_snapshots.txt") as log:
        log.rule("ЭТАП 5. СНАПШОТЫ И СРАВНЕНИЕ ВЕРСИЙ ВИТРИНЫ")
        cat = get_catalog()
        spark = get_spark("stage5-snapshots")
        tbl = cat.load_table(GOLD)

        # 1. История снапшотов из метаданных
        log.rule("ИСТОРИЯ СНАПШОТОВ (table.inspect.snapshots())")
        snaps = tbl.inspect.snapshots().to_pandas()
        log.log(snaps[["committed_at", "snapshot_id", "parent_id", "operation"]].to_string(index=False))
        snaps.to_csv(out / "snapshots_history.csv", index=False, encoding="utf-8")
        log.log("\nсводка каждого снапшота (summary):")
        for r in tbl.inspect.snapshots().to_pylist():
            summ = dict(r["summary"] or {})
            log.log(f"  {r['snapshot_id']} {r['operation']}: "
                    f"added-records={summ.get('added-records')}, "
                    f"deleted-records={summ.get('deleted-records')}, "
                    f"total-records={summ.get('total-records')}")
        log.log("\ntable.history():")
        for h in tbl.history():
            log.log("  " + str(h))

        # 2. Теги и ветки
        log.rule("ИМЕНОВАННЫЕ ССЫЛКИ (refs)")
        for name, ref in tbl.metadata.refs.items():
            log.log(f"  {name}: snapshot_id={ref.snapshot_id}, тип={getattr(ref, 'snapshot_ref_type', '?')}")
        if "hw3" not in tbl.metadata.refs:
            raise SystemExit("Нет тега hw3 — сначала запусти 05_verify_hw3.py")
        sid_old = tbl.metadata.refs["hw3"].snapshot_id
        sid_new = tbl.current_snapshot().snapshot_id
        log.log(f"\nверсия 1 (тег hw3): {sid_old}\nверсия 2 (current):   {sid_new}")

        # 3. Читаем ОБЕ версии через PyIceberg
        v1 = iceberg_to_spark(tbl, spark, "gold_v1", snapshot_id=sid_old, log=log).alias("v1")
        v2 = iceberg_to_spark(tbl, spark, "gold_v2", snapshot_id=sid_new, log=log).alias("v2")
        log.log(f"строк: v1={v1.count()}, v2={v2.count()} (ожидали 88658 в обеих)")
        log.log(f"порог в v1: {v1.select('min_n_threshold').first()[0]}, "
                f"в v2: {v2.select('min_n_threshold').first()[0]}")

        # 4. Сравнение по ключам
        log.rule("СРАВНЕНИЕ ВЕРСИЙ ПО КЛЮЧАМ")
        j = v1.join(v2, KEYS, "full_outer")
        rows = []
        for k in (1, 2, 3):
            jk = j.filter(F.col("v1.k") == k)
            had = F.col("v1.median_salary").isNotNull()
            has = F.col("v2.median_salary").isNotNull()
            gained = jk.filter(~had & has).count()
            lost = jk.filter(had & ~has).count()
            changed = jk.filter(had & has & (F.abs(F.col("v1.median_salary")
                                                   - F.col("v2.median_salary")) > 0.005)).count()
            freq_changed = jk.filter((F.col("v1.n_vacancies") != F.col("v2.n_vacancies"))
                                     | (F.col("v1.n_salary") != F.col("v2.n_salary"))).count()
            rows.append([str(k), str(jk.filter(had).count()), str(jk.filter(has).count()),
                         str(gained), str(lost), str(changed), str(freq_changed)])
        log.table(["k", "медиан в v1", "медиан в v2", "приобрели", "потеряли",
                   "медиана изменилась", "частоты изменились"], rows)
        log.log("Инварианты: 'потеряли'=0, 'медиана изменилась'=0, 'частоты изменились'=0.")
        log.log("Правило порога влияет ТОЛЬКО на вывод медианы, но не на сами расчёты.")
        with (out / "version_comparison.csv").open("w", encoding="utf-8") as f:
            f.write("k,medians_v1,medians_v2,gained,lost,median_changed,freq_changed\n")
            for r in rows:
                f.write(",".join(r) + "\n")

        # 5. Примеры: тройки, которые получили медиану только при пороге 10
        log.rule("ПРИМЕРЫ: тройки с 10 <= n_salary < 30 (новые медианы)")
        ex = (v2.filter((F.col("v2.k") == 3) & (F.col("v2.n_salary") >= 10)
                        & (F.col("v2.n_salary") < 30))
              .orderBy(F.col("v2.n_salary").desc(), F.col("v2.stack")).limit(10))
        log.table(["стек", "вакансий", "с ЗП", "медиана в v2"],
                  [[r["stack"], str(r["n_vacancies"]), str(r["n_salary"]),
                    money(r["median_salary"])] for r in ex.collect()])
        ex.toPandas().to_csv(out / "new_medians_examples.csv", index=False, encoding="utf-8")

        # 6. Запрос к ОБЕИМ версиям: топ-5 троек по медиане
        log.rule("ЗАПРОС К ОБЕИМ ВЕРСИЯМ: топ-5 троек по медиане")
        for label, d in (("v1 (hw3, порог 30)", v1), ("v2 (порог 10)", v2)):
            top = (d.filter((F.col("k") == 3) & F.col("median_salary").isNotNull())
                   .orderBy(F.col("median_salary").desc(), F.col("stack")).limit(5))
            log.log("\n" + label)
            log.table(["стек", "с ЗП", "медиана"],
                      [[r["stack"], str(r["n_salary"]), money(r["median_salary"])] for r in top.collect()])

        # 7. Подтверждения усложнения: список объектов хранилища
        log.rule("УСЛОЖНЕНИЕ S3 (RustFS): СПИСОК ОБЪЕКТОВ ХРАНИЛИЩА")
        c = s3_client()
        objs, token = [], None
        while True:
            kw = {"Bucket": s.s3_bucket, "Prefix": "lake6/"}
            if token:
                kw["ContinuationToken"] = token
            resp = c.list_objects_v2(**kw)
            objs += resp.get("Contents", [])
            if resp.get("IsTruncated"):
                token = resp.get("NextContinuationToken")
            else:
                break
        groups = {}
        for o in objs:
            parts = o["Key"].split("/")
            layer = parts[2] if len(parts) > 2 else "?"
            kind = "metadata" if "/metadata/" in o["Key"] else "data"
            g = groups.setdefault((layer, kind), [0, 0])
            g[0] += 1
            g[1] += o["Size"]
        log.table(["слой", "тип", "объектов", "размер"],
                  [[a, b, str(n), human(sz)] for (a, b), (n, sz) in sorted(groups.items())])
        log.log(f"ВСЕГО объектов: {len(objs)}, {human(sum(o['Size'] for o in objs))}")
        log.log("\nфайлы данных витрины (старая и новая версии лежат рядом):")
        for o in objs:
            if "/gold/" in o["Key"] and o["Key"].endswith(".parquet"):
                log.log(f"  {o['Key']}  {human(o['Size'])}  {o['LastModified']}")
        with (out / "s3_objects.csv").open("w", encoding="utf-8", newline="") as f:
            f.write("key,size,last_modified\n")
            for o in objs:
                f.write(f"{o['Key']},{o['Size']},{o['LastModified']}\n")

        log.log(f"\nГОТОВО за {time.perf_counter() - t0:.1f} c")
        spark.stop()


if __name__ == "__main__":
    main()