-- SCD Type 2 snapshot: tracks customer segment and email changes over time

{% snapshot customer_snapshot %}

{{
  config(
    target_schema='snapshots',
    strategy='check',
    unique_key='customer_id',
    check_cols=['email', 'segment', 'country'],
    invalidate_hard_deletes=True
  )
}}

select
    customer_id,
    first_name,
    last_name,
    email,
    country,
    segment,
    signup_date,
    load_ts
from {{ ref('stg_customers') }}

{% endsnapshot %}
