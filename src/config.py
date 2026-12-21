"""Конфигурация ДЗ6.

Читаем configs/settings.example.env (значения по умолчанию), затем
configs/settings.env (рабочая копия). Файл имеет приоритет над системным
окружением СПЕЦИАЛЬНО: в системе стоит Java 27, а Spark'у нужна Java 21.
"""
from __future__ import annotations

import os
import sys
from dataclasses import dataclass
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
EXAMPLE_FILE = REPO_ROOT / "configs" / "settings.example.env"
ENV_FILE = REPO_ROOT / "configs" / "settings.env"


def _read_env(path: Path) -> dict[str, str]:
    if not path.is_file():
        return {}
    out: dict[str, str] = {}
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        out[key.strip()] = value.strip().strip('"').strip("'")
    return out


@dataclass(frozen=True)
class Settings:
    input_csv: str
    java_home: str
    hadoop_home: str
    catalog_name: str
    catalog_uri: str
    warehouse: str
    s3_bucket: str
    s3_endpoint: str
    s3_access_key: str
    s3_secret_key: str
    s3_region: str
    spark_master: str
    spark_driver_memory: str
    spark_shuffle_partitions: int
    min_n_v1: int
    min_n_v2: int

    def s3_props(self) -> dict[str, str]:
        """Ключи FileIO для S3-совместимого хранилища (RustFS)."""
        return {
            "s3.endpoint": self.s3_endpoint,
            "s3.access-key-id": self.s3_access_key,
            "s3.secret-access-key": self.s3_secret_key,
            "s3.region": self.s3_region,
        }


def load_settings() -> Settings:
    v = _read_env(EXAMPLE_FILE)
    v.update(_read_env(ENV_FILE))
    return Settings(
        input_csv=v["INPUT_CSV"],
        java_home=v["JAVA_HOME"],
        hadoop_home=v["HADOOP_HOME"],
        catalog_name=v["CATALOG_NAME"],
        catalog_uri=v["CATALOG_URI"],
        warehouse=v["WAREHOUSE"],
        s3_bucket=v["S3_BUCKET"],
        s3_endpoint=v["S3_ENDPOINT"],
        s3_access_key=v["S3_ACCESS_KEY"],
        s3_secret_key=v["S3_SECRET_KEY"],
        s3_region=v["S3_REGION"],
        spark_master=v["SPARK_MASTER"],
        spark_driver_memory=v["SPARK_DRIVER_MEMORY"],
        spark_shuffle_partitions=int(v["SPARK_SHUFFLE_PARTITIONS"]),
        min_n_v1=int(v["MIN_N_V1"]),
        min_n_v2=int(v["MIN_N_V2"]),
    )


def prepare_env(s: Settings) -> None:
    """Выставляем окружение ДО старта JVM.

    Критично: --driver-memory через SparkConf внутри скрипта не работает —
    JVM к этому моменту уже запущена. Поэтому память задаём через
    PYSPARK_SUBMIT_ARGS, а JAVA_HOME/PATH — до создания SparkSession.
    """
    java_bin = Path(s.java_home) / "bin"
    hadoop_bin = Path(s.hadoop_home) / "bin"
    if not (java_bin / "java.exe").is_file():
        raise FileNotFoundError(f"Нет JDK по пути {java_bin}. Проверь JAVA_HOME в settings.env")
    if not (hadoop_bin / "winutils.exe").is_file():
        raise FileNotFoundError(f"Нет winutils.exe в {hadoop_bin} — Spark не сможет писать файлы")

    os.environ["JAVA_HOME"] = s.java_home
    os.environ["HADOOP_HOME"] = s.hadoop_home
    os.environ["hadoop.home.dir"] = s.hadoop_home
    os.environ["PATH"] = (
        str(java_bin) + os.pathsep + str(hadoop_bin) + os.pathsep + os.environ.get("PATH", "")
    )
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    os.environ["PYSPARK_SUBMIT_ARGS"] = (
        f"--driver-memory {s.spark_driver_memory} "
        "--conf spark.driver.maxResultSize=256m pyspark-shell"
    )
    os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"   # иначе Spark долго резолвит имя хоста
    os.environ["PYTHONUTF8"] = "1"
    os.environ["PYTHONIOENCODING"] = "utf-8"