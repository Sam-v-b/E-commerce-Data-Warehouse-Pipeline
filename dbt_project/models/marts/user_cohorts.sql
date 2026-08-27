/*
  user_cohorts.sql — Mart: monthly signup cohort retention analysis.

  Grain: one row per (signup_month, cohort_period_days).

  Retention is measured as the share of users in a cohort who placed at least
  one order within N days of signing up.  We track day-7, day-30, and day-90
  windows, which correspond to early, mid, and long-term engagement.

  Columns
  ─────────────────────────────────────────────────────────────────
  signup_month        First day of the calendar month users signed up.
  cohort_size         Total number of users in the cohort.
  retained_day_7      Users who ordered within 7 days of signup.
  retained_day_30     Users who ordered within 30 days of signup.
  retained_day_90     Users who ordered within 90 days of signup.
  retention_pct_7     retained_day_7  / cohort_size * 100.
  retention_pct_30    retained_day_30 / cohort_size * 100.
  retention_pct_90    retained_day_90 / cohort_size * 100.
  avg_days_to_first_order  Median latency from signup to first purchase.
  revenue_ltv_30      Total net revenue from cohort in first 30 days.

  Materialisation: table — cohort queries are expensive; precompute nightly.
*/

{{ config(
    materialized = 'table',
    schema       = 'marts'
) }}

with

users as (

    select
        user_id,
        signup_month,
        signed_up_at
    from {{ ref('stg_users') }}

),

orders as (

    select
        user_id,
        order_id,
        ordered_at,
        net_revenue,
        is_completed
    from {{ ref('stg_orders') }}
    where is_completed

),

-- First order per user (used for days-to-first-order metric)
first_orders as (

    select
        user_id,
        min(ordered_at) as first_order_at,
        min(ordered_at::date) as first_order_date
    from orders
    group by user_id

),

user_with_first_order as (

    select
        u.user_id,
        u.signup_month,
        u.signed_up_at,
        fo.first_order_at,
        extract(epoch from (fo.first_order_at - u.signed_up_at)) / 86400.0
            as days_to_first_order
    from users u
    left join first_orders fo using (user_id)

),

-- Revenue earned from each user within their first 30 days
user_ltv_30 as (

    select
        u.user_id,
        u.signup_month,
        coalesce(sum(o.net_revenue), 0) as revenue_30d
    from users u
    left join orders o
        on  o.user_id   = u.user_id
        and o.ordered_at >= u.signed_up_at
        and o.ordered_at <  u.signed_up_at + interval '30 days'
    group by u.user_id, u.signup_month

),

cohort_aggregates as (

    select
        u.signup_month,

        -- Cohort size
        count(distinct u.user_id)                                       as cohort_size,

        -- Retention windows: count users whose first order fell within N days
        count(distinct u.user_id)
            filter (where u.days_to_first_order <= 7)                   as retained_day_7,

        count(distinct u.user_id)
            filter (where u.days_to_first_order <= 30)                  as retained_day_30,

        count(distinct u.user_id)
            filter (where u.days_to_first_order <= 90)                  as retained_day_90,

        -- Days to first order stats (percentile gives better insight than mean
        -- because a few very late converters can heavily skew the average)
        round(avg(u.days_to_first_order) filter (
            where u.days_to_first_order is not null
        ), 1)                                                           as avg_days_to_first_order,

        round(percentile_cont(0.5) within group (
            order by u.days_to_first_order
        ), 1)                                                           as median_days_to_first_order

    from user_with_first_order u
    group by u.signup_month

),

cohort_ltv as (

    select
        signup_month,
        round(sum(revenue_30d), 2)  as revenue_ltv_30
    from user_ltv_30
    group by signup_month

)

select
    ca.signup_month,
    ca.cohort_size,

    -- Absolute retention counts
    ca.retained_day_7,
    ca.retained_day_30,
    ca.retained_day_90,

    -- Retention rates (NULL-safe: cohort_size is always > 0 if the cohort exists)
    round(ca.retained_day_7  / ca.cohort_size::numeric * 100, 2)  as retention_pct_7,
    round(ca.retained_day_30 / ca.cohort_size::numeric * 100, 2)  as retention_pct_30,
    round(ca.retained_day_90 / ca.cohort_size::numeric * 100, 2)  as retention_pct_90,

    -- Engagement latency
    ca.avg_days_to_first_order,
    ca.median_days_to_first_order,

    -- LTV
    cl.revenue_ltv_30,
    round(cl.revenue_ltv_30 / nullif(ca.cohort_size, 0), 2)       as avg_ltv_30_per_user

from cohort_aggregates ca
left join cohort_ltv cl using (signup_month)
order by ca.signup_month
