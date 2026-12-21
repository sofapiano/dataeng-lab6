"""Проверяем, что правило варианта и эталоны перенесены корректно.
Только стандартная библиотека — можно запускать до установки PySpark."""
import csv
from pathlib import Path

from src.variant import VARIANT_NUMBER, VARIANT_TITLE, match_variant, normalize_skills
from src.salary import GROSS_TO_NET, SALARY_MIN, SALARY_MAX

print(f"Вариант {VARIANT_NUMBER}: {VARIANT_TITLE}")
assert (VARIANT_NUMBER, GROSS_TO_NET, SALARY_MIN, SALARY_MAX) == (9, 0.87, 10_000, 1_000_000)

CASES = [
    ("Android-разработчик",            "Программист, разработчик", True),
    ("iOS Developer",                  "Программист, разработчик", True),
    ("Разработчик Kotlin",             "Программист, разработчик", True),
    ("Ведущий мобильный разработчик",  "Программист, разработчик", True),
    ("Android-тестировщик",            "Тестировщик",              False),  # роль не та
    ("Python Backend Developer",       "Программист, разработчик", False),
    ("Swiftly-разработчик",            "Программист, разработчик", False),  # граница слова
]
for name, role, want in CASES:
    got = match_variant(name, role)
    print(f"{'OK ' if got == want else '!! '} {name!r:35} role={role:25} -> {got}")
    assert got == want

raw = " Kotlin ; Swift;swift ;; Git ;Git "
assert normalize_skills(raw) == ["git", "kotlin", "swift"]
print("OK  normalize_skills: дубли убраны, регистр снижен, список отсортирован")

REF = Path("reference/hw3/results")
EXPECT = {
    "duckdb/skills_k1.csv": 1138,
    "duckdb/skills_k2.csv": 14089,
    "duckdb/skills_k3.csv": 73431,
    "salary/pair_effects.csv": 78,
    "salary/triple_effects.csv": 105,
}
for rel, want in EXPECT.items():
    with (REF / rel).open(encoding="utf-8", newline="") as f:
        n = sum(1 for _ in csv.reader(f)) - 1  # минус заголовок
    print(f"{'OK ' if n == want else '!! '} {rel}: {n} строк (ожидали {want})")

print("\n--- Воронка данных из ДЗ3 (salary/summary.csv) ---")
print((REF / "salary/summary.csv").read_text(encoding="utf-8"))