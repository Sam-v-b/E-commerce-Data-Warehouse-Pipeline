/*
  stg_orders.sql — Staging model for raw orders.

  Goals:
    1. Cast / coerce all columns to their correct types.
    2. Rename columns to a consistent snake_case mart convention.
    3. Derive computed columns (gross_revenue, net_revenue, is_completed).
    4. Filter out records that are structurally invalid (NULL keys, zero/negative
       prices, impossible quantities) so downstream models work on clean data.
    5. Deduplicate on order_id keeping the latest ingested event.

  Materialisation: view (fast, always fresh; promote to table once query volume
  justifies the compute trade-off).
*/

{{ config(
    materialized = 'view',
    schema       = 'staging'
) }}

with

source as (

    select *
    from {{ source('raw', 'orders') }}

),

deduplicated as (

    /*
      Raw events may arrive more than once (at-least-once delivery from the
      ingestor).  Keep the most-recently inserted row per order_id.
    */
    select distinct on (order_id)
        event_id,
        order_id,
        user_id,
        product_id,
        product_name,
        category,
        quantity,
        unit_price,
        discount_pct,
        status,
        ordered_at,
        raw_payload
    from source
    order by order_id, event_id desc   -- event_id is a UUID v4; insertion order via ctid would also work

),

renamed as (

    select
        -- Keys
        order_id::uuid                                  as order_id,
        user_id::uuid                                   as user_id,

        -- Product
        trim(product_id)                                as product_id,
        trim(product_name)                              as product_name,
        lower(trim(category))                           as category,

        -- Quantities & pricing
        quantity::int                                   as quantity,
        unit_price::numeric(12,2)                       as unit_price,
        coalesce(discount_pct, 0)::numeric(5,2)         as discount_pct,

        -- Derived revenue columns
        round(
            unit_price * quantity, 2
        )                                               as gross_revenue,
        round(
            unit_price * quantity * (1 - coalesce(discount_pct, 0) / 100.0),
            2
        )                                               as net_revenue,

        -- Status
        lower(trim(status))                             as status,

        -- Boolean flags (avoids repeated CASE expressions downstream)
        lower(trim(status)) in ('shipped', 'delivered') as is_completed,
        lower(trim(status)) in ('cancelled', 'refunded') as is_cancelled,

        -- Timestamps
        ordered_at::timestamptz                         as ordered_at,
        ordered_at::date                                as order_date,
        date_trunc('week',  ordered_at)::date           as order_week,
        date_trunc('month', ordered_at)::date           as order_month,

        -- Metadata
        event_id

    from deduplicated

),

validated as (

    /*
      Hard filters — rows that fail these are structurally broken and cannot
      be fixed by casting alone.  Log them to a separate quarantine table in
      production via dbt-audit-helper or dbt expectations.
    */
    select *
    from renamed
    where
        order_id  is not null
        and user_id   is not null
        and quantity  > 0
        and unit_price > 0
        and status    is not null
        and ordered_at is not null

)

select * from validated
