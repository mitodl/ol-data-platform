{#
  integrations__learn__marketing_pages
  One markdown page per Learn course or program, the text MIT Learn now gets by
  scraping each resource's public page (marketing_page_for_resources in
  learning_resources/tasks.py, stored as a run-less ContentFile with file_type
  marketing_page, extension .md and the URL as key, and embedded split on its
  headings), one model per source. OCW, MITx Online, xPRO and OLL pages are built
  from the platform's copy of the data the page renders. MIT PE and Sloan Executive
  Education have no such data, so theirs are built from the sections of the page.

  (etl_source, readable_id) is the resource as Learn keys it. checksum is the
  MD5 of content, as Learn's ContentFile.save stores it.
#}

select * from {{ ref('integrations__learn__ocw_marketing_pages') }}
union all
select * from {{ ref('integrations__learn__mitxonline_marketing_pages') }}
union all
select * from {{ ref('integrations__learn__xpro_marketing_pages') }}
union all
select * from {{ ref('integrations__learn__mitpe_marketing_pages') }}
union all
select * from {{ ref('integrations__learn__see_marketing_pages') }}
union all
select * from {{ ref('integrations__learn__oll_marketing_pages') }}
