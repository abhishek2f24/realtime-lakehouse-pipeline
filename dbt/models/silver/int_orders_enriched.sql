{{
    config(
        materialized='incremental',
        unique_key='order_id',
        incremental_strategy='merge',
        tags=['silver', 'orders']
    )
}}

with orders as (
    select * from {{ ref('stg_orders') }}
    {% if is_incremental() %}
        where dbt_updated_at > (select max(dbt_updated_at) from {{ this }})
    {% endif %}
),

payments as (
    select
        order_id,
        max(case when status = 'captured' then amount end)          as captured_amount,
        max(case when status = 'captured' then gateway end)         as payment_gateway,
        max(case when status = 'captured' then processing_time_ms end) as payment_ms,
        count(*) filter (where status = 'failed')                   as payment_failures
    from {{ ref('stg_payments') }}
    group by 1
),

enriched as (
    select
        o.order_id,
        o.user_id,
        o.status                                                            as order_status,
        o.currency,
        o.payment_method,
        o.total_amount,
        o.event_timestamp                                                   as order_placed_at,
        o.event_date,
        o.event_hour,

        -- payment enrichment
        p.captured_amount,
        p.payment_gateway,
        p.payment_ms,
        coalesce(p.payment_failures, 0)                                    as payment_failures,
        case when p.captured_amount is not null then true else false end    as is_payment_captured,

        -- derived business metrics
        case
            when o.total_amount >= 1000 then 'enterprise'
            when o.total_amount >= 500  then 'high_value'
            when o.total_amount >= 100  then 'standard'
            else 'micro'
        end                                                                 as order_tier,

        -- revenue recognition
        case
            when o.status = 'delivered' and p.captured_amount is not null
            then p.captured_amount
            else 0
        end                                                                 as recognized_revenue,

        datediff('minute', o.kafka_timestamp, o.ingestion_timestamp)       as ingestion_lag_min,
        current_timestamp()                                                 as dbt_updated_at
    from orders o
    left join payments p using (order_id)
)

select * from enriched
