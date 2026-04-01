# RBAC role hierarchy — functional roles mapped to access roles
# Implements principle of least privilege with column-level masking for PII

# ── Functional roles ─────────────────────────────────────────────────────

resource "snowflake_role" "data_engineer" {
  name    = "DATA_ENGINEER"
  comment = "Full access to ELT pipeline objects; can modify Snowpipe, stages, raw tables"
}

resource "snowflake_role" "analyst_read" {
  name    = "ANALYST_READ"
  comment = "Read-only access to STAGING and MART schemas; PII masked"
}

resource "snowflake_role" "pipeline_monitor" {
  name    = "PIPELINE_MONITOR"
  comment = "Read-only access to pipeline metadata, COPY_HISTORY, task history"
}

# ── Role hierarchy (grants) ──────────────────────────────────────────────

resource "snowflake_role_grants" "sysadmin_to_de" {
  role_name = snowflake_role.data_engineer.name
  roles     = ["SYSADMIN"]
}

# ── Warehouse grants ─────────────────────────────────────────────────────

resource "snowflake_warehouse_grant" "de_elt_wh" {
  warehouse_name = snowflake_warehouse.elt_wh.name
  privilege      = "USAGE"
  roles          = [snowflake_role.data_engineer.name]
}

resource "snowflake_warehouse_grant" "analyst_analytics_wh" {
  warehouse_name = snowflake_warehouse.analytics_wh.name
  privilege      = "USAGE"
  roles          = [snowflake_role.analyst_read.name]
}

# ── Schema grants ────────────────────────────────────────────────────────

resource "snowflake_schema_grant" "analyst_mart_usage" {
  database_name = snowflake_database.poc_db.name
  schema_name   = snowflake_schema.mart.name
  privilege     = "USAGE"
  roles         = [snowflake_role.analyst_read.name]
}

resource "snowflake_schema_grant" "analyst_mart_select" {
  database_name = snowflake_database.poc_db.name
  schema_name   = snowflake_schema.mart.name
  privilege     = "SELECT"
  roles         = [snowflake_role.analyst_read.name]
  on_future     = true
}

# ── Column masking policy for PII (email) ────────────────────────────────

resource "snowflake_masking_policy" "email_mask" {
  name     = "EMAIL_MASKING_POLICY"
  database = snowflake_database.poc_db.name
  schema   = snowflake_schema.mart.name

  value_data_type = "STRING"
  masking_expression = <<-SQL
    CASE
      WHEN CURRENT_ROLE() IN ('DATA_ENGINEER') THEN val
      ELSE REGEXP_REPLACE(val, '.+@', '****@')
    END
  SQL

  return_data_type = "STRING"
  comment          = "Masks email column for non-engineer roles"
}
