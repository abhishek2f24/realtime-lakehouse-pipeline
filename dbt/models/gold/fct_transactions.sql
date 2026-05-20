{{
    config(
        materialized='incremental',
        unique_key='order_id',
        incremental_strategy='merge',
        tags=['gold', 'finance', 'reporting'],
        post_hook="alter table {{ this }} cluster by (event_date, currency)"
    )
}}

with orders as (
    select * from {{ ref('int_orders_enriched') }}
    where order_status not in ('cancelled')
    {% if is_incremental() %}
        and dbt_updated_at > (select max(dbt_updated_at) from {{ this }})
    {% endif %}
),

daily_user_stats as (
    select
        user_id,
        event_date,
        count(order_id)                as orders_on_date,
        sum(total_amount)              as spend_on_date,
        row_number() over (
            partition by user_id
            order by event_date
        )                              as user_order_sequence
    from orders
    group by 1, 2
),

final as (
    select
        o.order_id,
        o.user_id,
        o.order_status,
        o.currency,
        o.payment_method,
        o.payment_gateway,
        o.order_tier,
        o.total_amount,
        o.captured_amount,
        o.recognized_revenue,
        o.is_payment_captured,
        o.payment_failures,
        o.payment_ms,
        o.order_placed_at,
        o.event_date,
        o.event_hour,
        o.ingestion_lag_min,

        -- user context
        d.orders_on_date               as user_daily_order_count,
        d.spend_on_date                as user_daily_spend,
        d.user_order_sequence          as user_order_number,
        case when d.user_order_sequence = 1 then true else false end as is_first_order,

        -- time dimensions
        dayofweek(o.order_placed_at)   as day_of_week,
        weekofyear(o.order_placed_at)  as week_of_year,
        month(o.order_placed_at)       as month_number,
        quarter(o.order_placed_at)     as quarter_number,
        year(o.order_placed_at)        as year_number,

        current_timestamp()            as dbt_updated_at
    from orders o
    left join daily_user_stats d
        on o.user_id = d.user_id
        and o.event_date = d.event_date
)

select * from final
