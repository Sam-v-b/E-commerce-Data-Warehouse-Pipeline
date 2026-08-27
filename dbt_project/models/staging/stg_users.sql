/*
  stg_users.sql — Staging model for raw users.

  Goals:
    1. Deduplicate: a user_id may appear multiple times if the ingestor ran
       more than once.  Keep the earliest created_at (true signup).
    2. Normalise email (lower-case, trim) and validate format.
    3. Derive signup_month for cohort analysis.
    4. Exclude obvious test / bot accounts.
*/

{{ config(
    materialized = 'view',
    schema       = 'staging'
) }}

with

source as (

    select *
    from {{ source('raw', 'users') }}

),

deduplicated as (

    /*
      Keep the first signup event per user_id (earliest created_at).
      If two rows share the same created_at (unlikely but possible with bulk
      inserts), break ties on event_id for determinism.
    */
    select distinct on (user_id)
        event_id,
        user_id,
        email,
        username,
        country,
        signup_channel,
        created_at,
        raw_payload
    from source
    order by user_id, created_at asc, event_id asc

),

cleaned as (

    select
        -- Keys
        user_id::uuid                               as user_id,

        -- Contact
        lower(trim(email))                          as email,
        trim(username)                              as username,

        -- Derived email validation flag
        lower(trim(email)) ~ '^[^@\s]+@[^@\s]+\.[^@\s]+$' as is_valid_email,

        -- Geography
        upper(trim(country))                        as country_code,

        -- Acquisition
        lower(trim(signup_channel))                 as signup_channel,

        -- Timestamps
        created_at::timestamptz                     as signed_up_at,
        created_at::date                            as signup_date,

        /*
          Cohort key — used by the user_cohorts mart to group users by their
          first calendar month of activity.
        */
        date_trunc('month', created_at)::date       as signup_month,

        -- Metadata
        event_id

    from deduplicated

),

validated as (

    select *
    from cleaned
    where
        user_id        is not null
        and email      is not null
        and username   is not null
        and signed_up_at is not null
        -- Exclude synthetic / test accounts commonly injected by load-tests
        and lower(email) not like '%@example.com'
        and lower(email) not like '%@test.com'
        and lower(username) not in ('test', 'admin', 'root', 'bot')

)

select * from validated
