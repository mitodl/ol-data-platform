{#
  integrations__learn__program_certificates
  Exposes MicroMasters + MITx Online program certificates for MIT Learn's
  warehouse-pull ETL into its external.programcertificate table
  (mitodl/hq#12954). Column set mirrors
  the fields profiles.ProgramCertificate actually stores in MIT Learn,
  which is wider than the "core" catalog contract (includes recipient
  name/contact fields, not just program identity).

  NOTE: this model intentionally does not follow the readable_id/title/
  etl_source-enum shape in docs/learn_marts_contract.md — that contract is
  scoped to catalog resources (courses/programs) feeding MIT Learn's
  LearningResource model. A program certificate is a fact record feeding a
  different model (profiles.ProgramCertificate), keyed by record_hash, not
  a catalog entity. last_modified is still exposed since MIT Learn's
  warehouse-pull machinery (BaseWarehouseETLTask/iter_rows) depends on it
  generically for incremental pulls, but no genuine "last modified" signal
  exists in the source certificate lineage (a certificate is issued once
  and essentially never revised) — program_completion_timestamp is reused
  as the closest available proxy.

  program_completion_timestamp is NULL for "override" certificates (see
  __micromasters_program_certificates_non_dedp.sql's non_dedp_overides
  CTE, sourced from a hardcoded override list with no timestamp column at
  all) — those recipients earned a certificate outside the normal
  completion-tracking path, so there's no real completion time to report.
  last_modified falls back to current_timestamp for exactly those rows:
  it must never be NULL (breaks the not_null test and makes
  `since > last_modified` never match, so the row would never be picked
  up by an incremental pull) — current_timestamp just means this rare
  row gets re-upserted (a no-op) on every incremental run rather than
  being incrementally skippable, which is a fine tradeoff for a
  literally-one-row edge case.

  mitxonline_program_id is null upstream for every non-DEDP certificate:
  int__mitx__programs only links a MicroMasters program to a MITx Online one
  for DEDP. The edX.org programs have since moved to MITx Online, so the id is
  filled here from edxorg_to_mitxonline_program_mapping. It is not filled in
  int__micromasters__program_certificates because that model derives
  program_readable_id from mitxonline_program_id, and
  marts__micromasters_program_certificates exposes the result.
#}

with certificates as (
    select * from {{ ref('int__micromasters__program_certificates') }}
)

, program_mapping as (
    select * from {{ ref('edxorg_to_mitxonline_program_mapping') }}
)

, mitxonline_programs as (
    select * from {{ ref('int__mitxonline__programs') }}
)

, mitxonline__program_certificates as (
    select * from {{ ref('int__mitxonline__program_certificates') }}
)

, mitxonline__users as (
    select * from {{ ref('int__mitxonline__users') }}
)

, mm_program_certificates as (
    select
        {{ generate_hash_id('concat([certificates.user_email
            , certificates.program_title])') }} as record_hash
        , trim(certificates.program_title) as program_title
        , certificates.user_full_name
        -- MIT Learn matches certificates to users with a case-sensitive user_email = request.user.email,
        -- and its user emails are almost all lowercase
        , lower(coalesce(certificates.user_email, '')) as user_email
        , certificates.user_edxorg_id
        , certificates.user_edxorg_username
        , certificates.user_mitxonline_username
        , certificates.micromasters_program_id
        , coalesce(certificates.mitxonline_program_id, mitxonline_programs.program_id) as mitxonline_program_id
        , certificates.user_first_name
        , certificates.user_last_name
        , certificates.user_gender
        -- Cast intentional: profiles.ProgramCertificate.user_year_of_birth is a
        -- Django CharField (not an IntegerField) on the MIT Learn side.
        , cast(certificates.user_year_of_birth as varchar) as user_year_of_birth
        , certificates.user_country
        , certificates.user_address_state_or_territory
        , certificates.user_address_city
        , certificates.user_address_postal_code
        , certificates.user_street_address
        , certificates.program_completion_timestamp
        -- Null upstream for edX.org and MicroMasters certificates, which have no revocation
        , coalesce(certificates.programcertificate_is_revoked, false) as is_revoked
        , coalesce(
            {{ from_iso8601_timestamp('certificates.program_completion_timestamp') }}
            , {{ current_timestamptz() }}
        ) as last_modified
    from certificates
    left join program_mapping
        on certificates.program_title = program_mapping.edxorg_program_title
    left join mitxonline_programs
        on program_mapping.mitxonline_program_readable_id = mitxonline_programs.program_readable_id
    where certificates.program_certificate_hashed_id is not null
)

, mitxonline__program_certs as (
    select
        {{ generate_hash_id('concat([mitxonline__program_certificates.user_email
            , mitxonline__program_certificates.program_title])') }} as record_hash
        , trim(mitxonline__program_certificates.program_title) as program_title
        , mitxonline__program_certificates.user_full_name
        , lower(coalesce(mitxonline__program_certificates.user_email, '')) as user_email
        , null as user_edxorg_id
        , mitxonline__program_certificates.user_edxorg_username
        , mitxonline__program_certificates.user_username as user_mitxonline_username
        , null as micromasters_program_id
        , mitxonline__program_certificates.program_id as mitxonline_program_id
        , mitxonline__users.user_first_name
        , mitxonline__users.user_last_name
        , mitxonline__users.user_gender
        , cast(mitxonline__users.user_birth_year as varchar) as user_year_of_birth
        , mitxonline__users.user_address_country as user_country
        , mitxonline__users.user_address_state as user_address_state_or_territory
        , null as user_address_city
        , null as user_address_postal_code
        , null as user_street_address
        , mitxonline__program_certificates.programcertificate_issued_on as program_completion_timestamp
        , coalesce(mitxonline__program_certificates.programcertificate_is_revoked, false) as is_revoked
        , coalesce(
            {{ from_iso8601_timestamp('mitxonline__program_certificates.programcertificate_updated_on') }}
            , {{ current_timestamptz() }}
        ) as last_modified
    from mitxonline__program_certificates
    left join mitxonline__users
        on mitxonline__program_certificates.user_id = mitxonline__users.user_id
)

, all_records as (
    select
        record_hash
        , program_title
        , user_full_name
        , user_email
        , user_edxorg_id
        , user_edxorg_username
        , user_mitxonline_username
        , micromasters_program_id
        , mitxonline_program_id
        , user_first_name
        , user_last_name
        , user_gender
        , user_year_of_birth
        , user_country
        , user_address_state_or_territory
        , user_address_city
        , user_address_postal_code
        , user_street_address
        , program_completion_timestamp
        , is_revoked
        , last_modified
    from mm_program_certificates

    union

    select
        record_hash
        , program_title
        , user_full_name
        , user_email
        , user_edxorg_id
        , user_edxorg_username
        , user_mitxonline_username
        , micromasters_program_id
        , mitxonline_program_id
        , user_first_name
        , user_last_name
        , user_gender
        , user_year_of_birth
        , user_country
        , user_address_state_or_territory
        , user_address_city
        , user_address_postal_code
        , user_street_address
        , program_completion_timestamp
        , is_revoked
        , last_modified
    from mitxonline__program_certs
)

, ranked_records as (
    select
        record_hash
        , program_title
        , user_full_name
        , user_email
        , user_edxorg_id
        , user_edxorg_username
        , user_mitxonline_username
        , micromasters_program_id
        , mitxonline_program_id
        , user_first_name
        , user_last_name
        , user_gender
        , user_year_of_birth
        , user_country
        , user_address_state_or_territory
        , user_address_city
        , user_address_postal_code
        , user_street_address
        , program_completion_timestamp
        , is_revoked
        , last_modified
        , ROW_NUMBER() OVER (
            PARTITION BY user_email, program_title
            ORDER BY micromasters_program_id ASC nulls last, last_modified DESC
        ) AS rnk
    from all_records
)

select
    record_hash
    , program_title
    , user_full_name
    , user_email
    , user_edxorg_id
    , user_edxorg_username
    , user_mitxonline_username
    , micromasters_program_id
    , mitxonline_program_id
    , user_first_name
    , user_last_name
    , user_gender
    , user_year_of_birth
    , user_country
    , user_address_state_or_territory
    , user_address_city
    , user_address_postal_code
    , user_street_address
    , program_completion_timestamp
    , is_revoked
    , last_modified
from ranked_records
where rnk = 1
