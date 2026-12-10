{#
  integrations__learn__marketing_pages
  One markdown page per Learn course or program, the text MIT Learn now gets by
  scraping each resource's public page (marketing_page_for_resources in
  learning_resources/tasks.py, stored as a run-less ContentFile with file_type
  marketing_page, extension .md and the URL as key, and embedded split on its
  headings). Here each source's page is built from the platform's copy of the
  data the page renders, one model per source.

  Sources not here yet: MIT PE and MIT Sloan Executive Education (fetched as
  HTML) and OLL (its Open edX courses API).

  (etl_source, readable_id) is the resource as Learn keys it. checksum is the
  MD5 of content, as Learn's ContentFile.save stores it.
#}

select * from {{ ref('integrations__learn__ocw_marketing_pages') }}
union all
select * from {{ ref('integrations__learn__mitxonline_marketing_pages') }}
union all
select * from {{ ref('integrations__learn__xpro_marketing_pages') }}
