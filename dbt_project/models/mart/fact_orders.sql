-- Fact: orders (star schema — incremental load by order_date)

{{
  config(
    materialized='incremental',
    unique_key='order_id',
    incremental_strategy='merge',
    cluster_by=['order_date_key']
  )
}}

with orders as (
    select * from {{ ref('stg_orders') }}
),

customers as (
    select customer_id, surrogate_key as customer_key
    from {{ ref('dim_customers') }}
),

final as (
    select
        {{ dbt_utils.generate_surrogate_key(['o.order_id']) }} as surrogate_key,
        o.order_id,
        c.customer_key,
        to_number(to_char(o.order_date, 'YYYYMMDD'))          as order_date_key,
        o.order_date,
        o.status,
        o.total_amount,
        o.currency,
        array_size(o.items)                                    as item_count,
        o.load_ts                                              as ingested_at
    from orders o
    left join customers c using (customer_id)
)

select * from final

{% if is_incremental() %}
  where ingested_at > (select max(ingested_at) from {{ this }})
{% endif %}
