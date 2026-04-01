"""
conftest.py — Stubs for pyspark, delta, airflow, kafka so tests run
without installing those heavy dependencies.
"""
import sys
from types import ModuleType
from unittest.mock import MagicMock

# ---- pyspark stubs ----
pyspark = ModuleType("pyspark")
pyspark.sql = ModuleType("pyspark.sql")
pyspark.sql.functions = ModuleType("pyspark.sql.functions")
pyspark.sql.types = ModuleType("pyspark.sql.types")
sys.modules["pyspark"] = pyspark
sys.modules["pyspark.sql"] = pyspark.sql
sys.modules["pyspark.sql.functions"] = pyspark.sql.functions
sys.modules["pyspark.sql.types"] = pyspark.sql.types

# ---- delta stubs ----
delta = ModuleType("delta")
delta.tables = ModuleType("delta.tables")
delta.tables.DeltaTable = MagicMock()
sys.modules["delta"] = delta
sys.modules["delta.tables"] = delta.tables

# ---- airflow stubs ----
for mod in [
    "airflow", "airflow.models", "airflow.operators",
    "airflow.operators.bash", "airflow.providers",
    "airflow.providers.databricks", "airflow.providers.databricks.operators",
    "airflow.providers.databricks.operators.databricks",
]:
    sys.modules[mod] = ModuleType(mod)

# ---- kafka / confluent_kafka stubs ----
confluent_kafka = ModuleType("confluent_kafka")
sys.modules["confluent_kafka"] = confluent_kafka
