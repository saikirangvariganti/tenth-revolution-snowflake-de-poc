terraform {
  required_providers {
    snowflake = {
      source  = "Snowflake-Labs/snowflake"
      version = "~> 0.87"
    }
  }
}

provider "snowflake" {
  account  = var.snowflake_account
  username = var.snowflake_username
  role     = "SYSADMIN"
}

# ── Warehouses ──────────────────────────────────────────────────────────

resource "snowflake_warehouse" "elt_wh" {
  name           = "ELT_WH"
  warehouse_size = "MEDIUM"
  auto_suspend   = 120
  auto_resume    = true
  comment        = "ELT pipeline warehouse — auto-suspends after 2 min idle"
}

resource "snowflake_warehouse" "analytics_wh" {
  name           = "ANALYTICS_WH"
  warehouse_size = "SMALL"
  auto_suspend   = 60
  auto_resume    = true
  comment        = "Analytics / BI query warehouse"
}

# ── Databases and schemas ───────────────────────────────────────────────

resource "snowflake_database" "poc_db" {
  name    = "DE_POC_DB"
  comment = "Tenth Revolution Snowflake DE POC"
}

resource "snowflake_schema" "raw" {
  database = snowflake_database.poc_db.name
  name     = "RAW"
  comment  = "Raw landing zone — Snowpipe auto-ingest"
}

resource "snowflake_schema" "staging" {
  database = snowflake_database.poc_db.name
  name     = "STAGING"
  comment  = "dbt staging models (typed, cleaned)"
}

resource "snowflake_schema" "mart" {
  database = snowflake_database.poc_db.name
  name     = "MART"
  comment  = "dbt mart models (star schema — dim/fact)"
}

resource "snowflake_schema" "snapshots" {
  database = snowflake_database.poc_db.name
  name     = "SNAPSHOTS"
  comment  = "SCD Type 2 snapshots"
}
