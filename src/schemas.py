"""Схемы Iceberg для трёх слоёв. Явные field_id — потому что Iceberg
связывает колонки по идентификаторам, а не по именам (это позволяет
безопасно переименовывать колонки и читать старые файлы)."""
from __future__ import annotations

from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import IdentityTransform
from pyiceberg.types import (BooleanType, DateType, DoubleType, IntegerType,
                             ListType, LongType, NestedField, StringType)

# --- BRONZE: 23 колонки в ТОМ ЖЕ порядке, что в заголовке CSV, все строковые ---
BRONZE_COLUMNS = [
    "source", "vacancy_id", "status", "snapshot_date", "published_at", "area",
    "employer_id", "employer_inn", "employer_ogrn", "employer_name", "name",
    "role", "sphere", "salary_from", "salary_to", "currency", "gross",
    "experience", "schedule", "employment", "key_skills", "description", "url",
]
BRONZE_SCHEMA = Schema(*[
    NestedField(i + 1, name, StringType(), required=False)
    for i, name in enumerate(BRONZE_COLUMNS)
])

# --- Что читаем из bronze для silver ---
# description не нужен для расчётов и весит ~800 МБ из 808;
# employer_name и sphere пусты на 100% (профилирование ДЗ3) — не тащим.
SILVER_SOURCE_COLUMNS = [c for c in BRONZE_COLUMNS
                         if c not in ("description", "employer_name", "sphere")]

# --- SILVER: типизированные данные варианта + флаги качества ---
_SILVER = [
    (1,  "vacancy_id",       LongType()),
    (2,  "source",           StringType()),
    (3,  "status",           StringType()),
    (4,  "name",             StringType()),
    (5,  "role",             StringType()),
    (6,  "area",             StringType()),
    (7,  "experience",       StringType()),
    (8,  "schedule",         StringType()),
    (9,  "employment",       StringType()),
    (10, "url",              StringType()),
    (11, "employer_id",      LongType()),
    (12, "employer_inn",     StringType()),   # идентификатор, не число: бывают ведущие нули
    (13, "employer_ogrn",    StringType()),
    (14, "published_at",     DateType()),
    (15, "snapshot_date",    DateType()),
    (16, "pub_month",        StringType()),   # ключ партиции: 'YYYY-MM'
    (17, "salary_from",      DoubleType()),
    (18, "salary_to",        DoubleType()),
    (19, "currency",         StringType()),
    (20, "gross",            BooleanType()),
    (21, "salary_brut",      DoubleType()),   # середина вилки ДО вычета НДФЛ
    (22, "salary_net",       DoubleType()),   # «на руки»
    (23, "salary_for_stats", DoubleType()),   # net, если RUR и валидна; иначе NULL
    (24, "has_salary",       BooleanType()),
    (25, "salary_valid",     BooleanType()),
    (26, "bounds_count",     IntegerType()),
    (27, "is_junior",        BooleanType()),
    (28, "skills",           ListType(element_id=101, element_type=StringType(), element_required=False)),
    (29, "n_skills",         IntegerType()),
    (30, "n_skills_raw",     IntegerType()),  # до дедупликации — для отчёта о дублях
    (31, "dq_flags",         ListType(element_id=102, element_type=StringType(), element_required=False)),
    (32, "dq_structural_ok", BooleanType()),
]
SILVER_COLUMNS = [name for _, name, _ in _SILVER]
SILVER_SCHEMA = Schema(*[NestedField(fid, name, t, required=False) for fid, name, t in _SILVER])
SILVER_PARTITION_SPEC = PartitionSpec(
    PartitionField(source_id=16, field_id=1000, transform=IdentityTransform(), name="pub_month")
)

# --- GOLD: витрина стеков навыков ---
_GOLD = [
    (1,  "k",               IntegerType()),   # 1, 2 или 3 навыка в стеке
    (2,  "skill1",          StringType()),
    (3,  "skill2",          StringType()),    # '' если k=1
    (4,  "skill3",          StringType()),    # '' если k<3
    (5,  "stack",           StringType()),    # читаемая склейка 'a + b'
    (6,  "n_vacancies",     LongType()),      # все вакансии варианта со стеком
    (7,  "n_salary",        LongType()),      # из них с валидной зарплатой в RUR
    (8,  "median_salary",   DoubleType()),    # NULL, если n_salary < порога
    (9,  "min_n_threshold", IntegerType()),   # 30 (версия hw3) или 10 (версия 2)
    (10, "variant_number",  IntegerType()),
]
GOLD_COLUMNS = [name for _, name, _ in _GOLD]
GOLD_SCHEMA = Schema(*[NestedField(fid, name, t, required=False) for fid, name, t in _GOLD])

TABLE_PROPS = {"format-version": "2", "write.parquet.compression-codec": "snappy"}