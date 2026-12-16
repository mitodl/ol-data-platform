{#
  integrations__learn__resource_view_counts
  PostHog view counts per MIT Learn learning resource, for the Learn task that
  writes LearningResource.view_count.

  view_count reproduces Learn's own count (learning_resources/etl/posthog.py):
  every distinct PostHog event that names the resource, whatever the event. That
  counts feature-flag calls, page views and web-vitals reports made while the
  resource's drawer is open, so it runs about eleven times the drawer views. It is
  kept while Learn's counts and these must agree. drawer_view_count counts only
  `lrd_view`, the event the drawer fires once per resource it shows.
  Contract: docs/learn_marts_contract.md
#}

select
    learning_resource_id
    , count(*) as view_count
    , count_if(is_learning_resource_drawer_view) as drawer_view_count
from {{ ref('stg__posthog__learn__s3__learning_resource_events') }}
group by learning_resource_id
