{{ config(
    unique_key='date_key'
) }}

with date_spine as (
    {{ dbt_utils.date_spine(
        datepart="day",
        start_date="cast('2000-01-01' as date)",
        end_date="cast('2100-01-01' as date)"
    ) }}
)

select
    cast({{ format_datetime('date_day', 'yyyyMMdd') }} as integer) as date_key
    -- The casts pin Trino's types: StarRocks' date_spine yields DATETIME and its date
    -- part functions return SMALLINT/TINYINT/INT, where Trino's return BIGINT.
    , cast(date_day as date) as date
    , cast(year(date_day) as bigint) as year
    , cast(quarter(date_day) as bigint) as quarter
    , cast(month(date_day) as bigint) as month
    , cast(day(date_day) as bigint) as day
    , cast({{ day_of_week('date_day') }} as bigint) as day_of_week
    , {{ format_datetime('date_day', 'EEEE') }} as day_name
    , cast({{ iso_week('date_day') }} as bigint) as week_of_year
    , case when {{ day_of_week('date_day') }} in (6, 7) then true else false end as is_weekend
    -- MIT Fiscal Year: July 1 - June 30
    , cast(case
        when month(date_day) >= 7 then year(date_day) + 1
        else year(date_day)
      end as bigint) as fiscal_year
    , cast(case
        when month(date_day) >= 7 then quarter(date_day) - 2
        else quarter(date_day) + 2
      end as bigint) as fiscal_quarter
    -- MIT Academic Terms
    , case
        when month(date_day) in (9, 10, 11, 12) then 'Fall'
        when month(date_day) in (1) then 'IAP'
        when month(date_day) in (2, 3, 4, 5) then 'Spring'
        when month(date_day) in (6, 7, 8) then 'Summer'
      end as academic_term
    , cast(case
        when month(date_day) in (9, 10, 11, 12) then year(date_day)
        else year(date_day) - 1
      end as bigint) as academic_year
from date_spine
