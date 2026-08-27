/*
  daily_revenue.sql — Mart: daily revenue aggregates.

  Grain: one row per calendar day.

  Columns
  ──────────────────────────────────────────────────────────
  order_date          Date the orders were placed.
  total_gross_revenue Sum of gross_revenue (pre-discount).
  total_net_revenue   Sum of net_revenue (post-discount).
  total_discount      Total discount dollars given.
  order_count         Number of orders placed (all statuses).
  completed_orders    Orders with status shipped | delivered.
  cancelled_orders    Orders with status cancelled | refunded.
  avg_order_value     Average net_revenue per order (completed only).
  unique_customers    Distinct users who placed at least one order.
  units_sold          Total quantity of items ordered.

  Materialisation: table — this is queried frequently by the API and benefits
  from precomputed results.  Incremental is also viable when the table is large;
  see commented-out config below.
*/

{{ config(
    materialized = 'table',
    schema       = 'marts',
    sort          = 'order_date',
    dist          = 'order_date'
) }}

/*
  Incremental alternative (uncomment and remove the table config above once
  daily row count grows beyond ~100k rows/day):

{{ config(
    materialized  = 'incremental',
    schema        = 'marts',
    unique_key    = 'order_date',
    incremental_strategy = 'merge',
    on_schema_change = 'sync_all_columns'
) }}
*/

with

orders as (

    select *
    from {{ ref('stg_orders') }}

    {% if is_incremental() %}
    -- Only process the last 3 days to catch late-arriving events.
    where order_date >= (select max(order_date) - interval '3 days' from {{ this }})
    {% endif %}

),

daily as (

    select
        order_date,

        -- Revenue
        sum(gross_revenue)                              as total_gross_revenue,
        sum(net_revenue)                                as total_net_revenue,
        sum(gross_revenue - net_revenue)                as total_discount_amount,

        -- Volume
        count(*)                                        as order_count,
        count(*) filter (where is_completed)            as completed_orders,
        count(*) filter (where is_cancelled)            as cancelled_orders,
        sum(quantity)                                   as units_sold,

        -- Customer reach
        count(distinct user_id)                         as unique_customers,

        -- Average order value on completed orders only (eliminates cancelled
        -- orders from skewing the AOV metric)
        round(
            avg(net_revenue) filter (where is_completed),
            2
        )                                               as avg_order_value,

        -- Completion rate (useful KPI for ops)
        round(
            count(*) filter (where is_completed)::numeric
            / nullif(count(*), 0) * 100,
            2
        )                                               as completion_rate_pct

    from orders
    group by order_date

)

select
    order_date,
    total_gross_revenue,
    total_net_revenue,
    total_discount_amount,
    order_count,
    completed_orders,
    cancelled_orders,
    units_sold,
    unique_customers,
    avg_order_value,
    completion_rate_pct,
    -- Running totals for sparkline / cumulative charts
    sum(total_net_revenue) over (order by order_date)   as cumulative_net_revenue,
    sum(order_count)       over (order by order_date)   as cumulative_orders
from daily
order by order_date
