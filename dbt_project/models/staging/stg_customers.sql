-- Staging model: customers from Azure Blob external stage

with raw as (
    select
        src:customer_id::string       as customer_id,
        src:first_name::string        as first_name,
        src:last_name::string         as last_name,
        src:email::string             as email,
        src:country::string           as country,
        src:signup_date::date         as signup_date,
        src:segment::string           as segment,
        _load_timestamp               as load_ts
    from {{ source('raw', 'customers_raw') }}
),

deduped as (
    select *,
        row_number() over (
            partition by customer_id
            order by load_ts desc
        ) as rn
    from raw
    where customer_id is not null
),

final as (
    select
        customer_id,
        trim(first_name)              as first_name,
        trim(last_name)               as last_name,
        lower(trim(email))            as email,
        upper(trim(country))          as country,
        signup_date,
        coalesce(segment, 'STANDARD') as segment,
        load_ts
    from deduped
    where rn = 1
)

select * from final
