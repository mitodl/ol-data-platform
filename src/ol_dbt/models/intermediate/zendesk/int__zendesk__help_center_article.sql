with article as (
    select * from {{ ref('stg__zendesk__help_center_article') }}
)

, section as (
    select * from {{ ref('stg__zendesk__help_center_section') }}
)

, category as (
    select * from {{ ref('stg__zendesk__help_center_category') }}
)

, brand as (
    select * from {{ ref('stg__zendesk__brand') }}
)

select
    article.article_id
    , article.article_title
    , article.article_url
    , article.article_body_html
    , article.article_is_draft
    , article.article_user_segment_id
    , article.article_locale
    , article.article_is_outdated
    , article.article_is_promoted
    , article.article_position
    , article.article_vote_sum
    , article.article_vote_count
    , article.article_label_names
    , article.article_author_user_id
    , article.section_id
    , section.section_name
    , section.parent_section_id
    , section.category_id
    , category.category_name
    , article.brand_id
    , brand.brand_name
    , brand.brand_subdomain
    -- A Help Center is per brand, so unlike tickets MIT Learn's brand means MIT Learn.
    , case
        when brand.brand_subdomain = 'mitlearn' then 'mitlearn'
        else {{ zendesk_brand_platform('brand.brand_subdomain') }}
    end as article_platform
    , article.article_created_at
    , article.article_updated_at
    , article.article_edited_at
from article
left join section
    on article.section_id = section.section_id
left join category
    on section.category_id = category.category_id
left join brand
    on article.brand_id = brand.brand_id
