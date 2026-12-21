# Происхождение перенесённых материалов
Источник: https://github.com/sofapiano/dataeng_lab3 (коммит 3f3f34723cb1ac977bffc356f7b0e7d8d6a5d424), вариант 9 «Мобильная разработка».
Перенесено без изменений: src/common/variant.py → src/variant.py,
src/common/salary.py → src/salary.py, src/common/reporting.py → src/reporting.py.
Эталоны: data/results/{salary,duckdb}/*.csv → reference/hw3/results/.
SQL из ДЗ3 лежит в reference/hw3/sql/ как справочник и в ДЗ6 НЕ исполняется.
Все расчёты ДЗ6 выполняются заново в локальном PySpark, таблицы — Apache Iceberg (PyIceberg + SQLite-каталог).