-- Dimension: customers (SCD Type 1 — current state)
-- Incremental materialization: merge on customer_id

{{
  config(
    materialized='incremental',
    unique_key='customer_id',
    incremental_strategy='merge'
  )
}}

with staged as (
    select * from {{ ref('stg_customers') }}
),

surrogate as (
    select
        {{ dbt_utils.generate_surrogate_key(['customer_id']) }} as surrogate_key,
        customer_id,
        first_name,
        last_name,
        first_name || ' ' || last_name as full_name,
        email,
        country,
        signup_date,
        segment,
        load_ts as updated_at
    from staged
)

select * from surrogate

{% if is_incremental() %}
  where updated_at > (select max(updated_at) from {{ this }})
{% endif %}
