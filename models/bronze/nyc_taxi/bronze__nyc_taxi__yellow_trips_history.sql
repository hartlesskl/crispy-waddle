{#- Every month ever landed, as landed (still text).
    Landing may hold one month at a time: a pipeline that overwrites the landing table on each run
    leaves only the latest file there. This model keeps the earlier files. Each run replaces the
    rows of the files that are in landing now and leaves every other file alone, so loading a
    month again never doubles it. When landing already holds every month, as it does after the
    template's loader, the result is a copy of landing.

    It is a separate model because bronze__nyc_taxi__yellow_trips must read every month on every
    run: it finds exact duplicates across files, which an incremental run over one month would
    miss.

    full_refresh is false because this table can hold months that landing no longer has, so a
    rebuild from landing would lose them. `dbt build --full-refresh` leaves it as it is. -#}
{{ config(
    materialized='incremental',
    full_refresh=false,
    on_schema_change='append_new_columns',
    **starter.replace_by_key_config('_source_file')
) }}

select
    vendorid,
    tpep_pickup_datetime,
    tpep_dropoff_datetime,
    passenger_count,
    trip_distance,
    ratecodeid,
    store_and_fwd_flag,
    pulocationid,
    dolocationid,
    payment_type,
    fare_amount,
    extra,
    mta_tax,
    tip_amount,
    tolls_amount,
    improvement_surcharge,
    total_amount,
    congestion_surcharge,
    airport_fee,
    cbd_congestion_fee,
    _source_file,
    _source_row_number,
    _batch_id,
    _loaded_at
from {{ source('nyc_taxi', 'yellow_trips') }}
