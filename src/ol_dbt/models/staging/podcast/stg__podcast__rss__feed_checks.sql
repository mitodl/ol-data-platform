with source as (
    select * from {{ source('ol_warehouse_raw_data', 'raw__podcast__rss__feed_checks') }}
)

select
    config_file                                 as podcast_config_file
    , rss_url                                   as podcast_rss_url
    , outcome                                   as feed_check_outcome
    , _dlt_load_id                              as feed_check_dlt_load_id
from source
