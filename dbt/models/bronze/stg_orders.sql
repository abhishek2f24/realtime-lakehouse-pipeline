{{
    config(
        materialized='incremental',
        unique_key='order_id',
        incremental_strategy='merge',
        on_schema_change='sync_all_columns',
        tags=['bronze', 'orders', 'streaming']
    )
}}

with source as (
    select
        event_id,
        order_id,
        user_id,
        status,
        currency,
        payment_method,
        total_amount,
        event_timestamp,
        ingestion_timestamp,
        event_date,
        event_hour,
        kafka_timestamp,
        partition      as kafka_partition,
        offset         as kafka_offset,
        -- audit columns
        current_timestamp()                             as dbt_updated_at,
        '{{ invocation_id }}'                          as dbt_invocation_id
    from {{ source('bronze', 'orders') }}
    where event_id is not null
      and order_id is not null
      and total_amount > 0

    {% if is_incremental() %}
        and ingestion_timestamp > (select max(ingestion_timestamp) from {{ this }})
    {% endif %}
),

deduped as (
    select *,
        row_number() over (
            partition by order_id
            order by event_timestamp desc, ingestion_timestamp desc
        ) as row_num
    from source
)

select * exclude (row_num)
from deduped
where row_num = 1
