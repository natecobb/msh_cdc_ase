"""Minimal Databricks example
 You must have databricks-connect==17.1 installed
"""

import os
import pandas as pd
from sparkdantic import create_spark_schema
from databricks.connect import DatabricksSession  # type: ignore
from databricks.connect.session import DatabricksEnv

os.environ["DATABRICKS_AUTH_TYPE"] = "external-browser"


spark = (
    DatabricksSession.builder
    .serverless(enabled=True)
    .getOrCreate()
)

spark.sql("SELECT * FROM prd_lake_catalog.hcat.cerner_encounter_encounter").limit(10).show()