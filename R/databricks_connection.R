#' Establish a Databricks Spark connection using sparklyr.
#'
#' @description
#' Creates and returns a `sparklyr` connection to a Databricks cluster using
#' environment variables or explicit arguments. The helper validates required
#' settings, prepares a base Spark configuration, and optionally switches the
#' Unity Catalog catalog and schema once connected.
#'
#' @param host Databricks workspace hostname, for example
#'   `adb-123456789012345.6.azuredatabricks.net`.
#' @param token Personal access token with rights to the target cluster.
#' @param cluster_id Identifier of the interactive cluster. Optional when using
#'   a SQL warehouse and supplying `http_path` instead.
#' @param http_path HTTP path for SQL warehouses or Databricks Connect. Leave
#'   empty when targeting an interactive cluster via `cluster_id`.
#' @param catalog Unity Catalog catalog to set after connecting. Optional.
#' @param schema Default schema (database) to set after connecting. Optional.
#' @param config Additional Spark configuration entries supplied as a named
#'   list; merged into the default `spark_config()` output.
#'
#' @return A `sparklyr` Spark connection ready for use with `dplyr` verbs.
#'
#' @examples
#' \dontrun{
#' sc <- connect_databricks()
#' dplyr::tbl(sc, "samples.nyctaxi.trips") |> dplyr::count(passenger_count)
#' sparklyr::spark_disconnect(sc)
#' }
connect_databricks <- function(
  host = Sys.getenv(
    "DATABRICKS_HOST",
    unset = NA_character_
  ),
  token = Sys.getenv(
    "DATABRICKS_TOKEN",
    unset = NA_character_
  ),
  cluster_id = Sys.getenv(
    "DATABRICKS_CLUSTER_ID",
    unset = NA_character_
  ),
  http_path = Sys.getenv(
    "DATABRICKS_HTTP_PATH",
    unset = NA_character_
  ),
  catalog = Sys.getenv(
    "DATABRICKS_CATALOG",
    unset = NA_character_
  ),
  schema = Sys.getenv(
    "DATABRICKS_SCHEMA",
    unset = NA_character_
  ),
  config = list()
) {
  if (!requireNamespace("sparklyr", quietly = TRUE)) {
    stop("Package 'sparklyr' is required. Install it before connecting.")
  }
  if (!requireNamespace("DBI", quietly = TRUE)) {
    stop("Package 'DBI' is required. Install it before connecting.")
  }

  missing_values <- names(Filter(
    f = function(value) {
      identical(value, NA_character_) || !nzchar(value)
    },
    x = list(host = host, token = token)
  ))

  if (length(missing_values) > 0L) {
    stop(
      sprintf(
        "Missing Databricks connection settings: %s",
        paste(missing_values, collapse = ", ")
      )
    )
  }

  is_cluster <- !identical(cluster_id, NA_character_) && nzchar(cluster_id)
  is_http_path <- !identical(http_path, NA_character_) && nzchar(http_path)

  if (!is_cluster && !is_http_path) {
    stop(
      paste(
        "Provide either DATABRICKS_CLUSTER_ID for an interactive cluster",
        "or DATABRICKS_HTTP_PATH for a SQL warehouse."
      )
    )
  }

  base_config <- sparklyr::spark_config()
  if (length(config) > 0L) {
    for (name in names(config)) {
      base_config[[name]] <- config[[name]]
    }
  }

  connection_args <- list(
    method = "databricks",
    host = host,
    token = token,
    config = base_config
  )

  if (is_cluster) {
    connection_args$cluster_id <- cluster_id
  }

  if (is_http_path) {
    connection_args$http_path <- http_path
  }

  spark_connection <- do.call(sparklyr::spark_connect, connection_args)

  set_default_catalog(spark_connection, catalog)
  set_default_schema(spark_connection, schema)

  spark_connection
}

#' Disconnect safely from Databricks.
#'
#' @param connection A Spark connection created by `connect_databricks()`.
#'
#' @return Invisibly returns `NULL` after disconnecting.
#'
#' @examples
#' \dontrun{
#' sc <- connect_databricks()
#' on.exit(disconnect_databricks(sc))
#' }
disconnect_databricks <- function(connection) {
  if (inherits(connection, "spark_connection")) {
    sparklyr::spark_disconnect(connection)
  }

  invisible(NULL)
}

set_default_catalog <- function(connection, catalog) {
  if (identical(catalog, NA_character_) || !nzchar(catalog)) {
    return(invisible(NULL))
  }

  catalog_identifier <- as.character(
    DBI::dbQuoteIdentifier(connection, catalog)
  )

  DBI::dbExecute(
    conn = connection,
    statement = sprintf("USE CATALOG %s", catalog_identifier)
  )

  invisible(NULL)
}

set_default_schema <- function(connection, schema) {
  if (identical(schema, NA_character_) || !nzchar(schema)) {
    return(invisible(NULL))
  }

  schema_identifier <- as.character(
    DBI::dbQuoteIdentifier(connection, schema)
  )

  DBI::dbExecute(
    conn = connection,
    statement = sprintf("USE %s", schema_identifier)
  )

  invisible(NULL)
}
