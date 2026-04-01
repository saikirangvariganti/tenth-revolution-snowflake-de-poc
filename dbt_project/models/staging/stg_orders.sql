-- Staging model: raw orders from S3 external stage (VARIANT → typed columns)
-- Handles semi-structured JSON ingested via Snowpipe auto-ingest

with raw as (
    select
        src:order_id::string          as order_id,
        src:customer_id::string       as customer_id,
        src:order_date::date          as order_date,
        src:status::string            as status,
        src:total_amount::float       as total_amount,
        src:currency::string          as currency,
        src:items::variant            as items,
        _load_timestamp               as load_ts,
        _filename                     as source_file
    from {{ source('raw', 'orders_raw') }}
),

validated as (
    select
        order_id,
        customer_id,
        order_date,
        upper(trim(status))           as status,
        total_amount,
        coalesce(currency, 'GBP')     as currency,
        items,
        load_ts,
        source_file
    from raw
    where order_id is not null
      and customer_id is not null
      and order_date >= '2020-01-01'
)

select * from validated
