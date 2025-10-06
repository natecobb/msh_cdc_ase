library(sparklyr)
library(pysparklyr)
library(DBI)
library(dplyr)

# Equivalent of: os.environ["DATABRICKS_AUTH_TYPE"] = "external-browser"
Sys.setenv(DATABRICKS_AUTH_TYPE = "external-browser")

# Connect to Databricks with serverless enabled

sc <- spark_connect(
  cluster_id = "serverless",
  method = "databricks_connect",
  serverless = TRUE,
  version = "17.1.0",
)

# Option 1: Run SQL directly
df <- dbGetQuery(
  sc,
  "SELECT * FROM prd_lake_catalog.hcat.cerner_encounter_encounter LIMIT 10"
)
print(df)

# Option 2: Use dplyr style (lazy eval, only pulls first 10 rows)
tbl(sc, "prd_lake_catalog.hcat.cerner_encounter_encounter") %>%
  head(10) %>%
  collect()