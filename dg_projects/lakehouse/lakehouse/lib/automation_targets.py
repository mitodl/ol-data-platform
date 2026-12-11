"""What each dbt automation sensor builds.

dbt_automation_sensor, ocw_learn_automation_sensor and
dlt_staging_automation_sensor each have a target here.

An asset belongs to one automation sensor, so the targets must not overlap.
They live here rather than in definitions.py so a test can resolve both against
a synthetic manifest: definitions.py builds them over ``full_dbt_project``, and
importing that needs a parsed manifest, which only the image has. The
selections of the scheduled dbt jobs live here for the same reason.
"""

from collections.abc import Iterable

from dagster import AssetChecksDefinition, AssetsDefinition, AssetSelection
from dagster_dbt import build_dbt_asset_selection

# The dbt schema, and so the Dagster group, of the raw history snapshots
# (`snapshots: raw_history: +schema` in dbt_project.yml).
RAW_HISTORY_GROUP = "history"

# The OCW content files, from staging to the two Learn views that read them.
# ocw_content_publish_sensor (data_loading) loads a course a few minutes after
# it is published, but staging was built only by non_airbyte_staging_daily, so
# the publish reached Learn after the next day's 06:00 build and the automation
# tick after it. ocw_learn_automation_sensor builds these on the tick after any
# ocw_content load, sweep or scoped. Every model here is unpartitioned, so a
# tick evaluates five conditions, not one per course.
OCW_LEARN_MODELS = (
    "stg__ocw__s3__course_content",
    "int__ocw__live_courses",
    "int__ocw__content_files",
    "integrations__learn__ocw_courses",
    "integrations__learn__ocw_content_files",
)


def ocw_learn_target(dbt_assets: AssetsDefinition) -> AssetSelection:
    """ocw_learn_automation_sensor's target.

    :param dbt_assets: the main (layered warehouse) dbt project's assets.
    :returns: the OCW_LEARN_MODELS assets.
    :rtype: AssetSelection
    """
    return build_dbt_asset_selection(
        [dbt_assets], dbt_select=" ".join(OCW_LEARN_MODELS)
    )


def staging_after_load_target(
    dbt_assets: AssetsDefinition, models: Iterable[str]
) -> AssetSelection:
    """dlt_staging_automation_sensor's target.

    The staging models of the dlt units that set ``dlt.staging: after_load``
    (``staged_after_load_raw_tables``). An Airbyte unit's staging is built by its
    ``sync_and_stage_*`` job after every sync; once a unit moves to dlt nothing
    here runs its load, so this sensor builds the staging on the tick after
    each load instead of non_airbyte_staging_daily's once a day. dbt_automation
    target leaves out staging and ocw_learn_target owns the OCW model, so the
    three targets are disjoint.

    :param dbt_assets: the main (layered warehouse) dbt project's assets.
    :param models: the staging model names.
    :returns: those models, less any OCW Learn model.
    :rtype: AssetSelection
    :raises ValueError: when ``models`` is empty, since an empty dbt selection
        selects the whole project.
    """
    selected = " ".join(models)
    if not selected:
        msg = "staging_after_load_target needs at least one model"
        raise ValueError(msg)
    return build_dbt_asset_selection(
        [dbt_assets], dbt_select=selected
    ) - ocw_learn_target(dbt_assets)


def dbt_automation_target(dbt_assets: AssetsDefinition) -> AssetSelection:
    """dbt_automation_sensor's target.

    Staging is excluded because the "sync_and_stage_" jobs build it, or the
    non-Airbyte staging schedules for dlt/Dagster sources. Note what that costs
    in production, where staging models DO carry a condition:
    get_default_automation_condition_sensor_target takes every conditioned key
    this selection does not cover and synthesizes
    `default_automation_condition_sensor` over AssetSelection.all() minus this
    one. So staging is automatable there via a sensor no one declared.
    Pre-existing and STOPPED unless started by hand, but the same invisible
    instance state DBT_AUTOMATION_ENVIRONMENTS exists to remove -- see the open
    question recorded beside it. Where automation is off the question does not
    arise: no asset carries a condition, so there is nothing to synthesize over.

    The OCW Learn models are ocw_learn_automation_sensor's, so they are taken out.

    :param dbt_assets: the main (layered warehouse) dbt project's assets.
    :returns: every non-staging dbt model outside OCW_LEARN_MODELS, and the
        Superset datasets.
    :rtype: AssetSelection
    """
    return (
        (
            AssetSelection.assets(dbt_assets)
            - AssetSelection.groups("staging")
            - ocw_learn_target(dbt_assets)
        )
        | AssetSelection.groups("superset_dataset")
        | AssetSelection.groups("superset_starrocks_dataset")
    )


def dbt_job_target(dbt_assets: AssetsDefinition, dbt_select: str) -> AssetSelection:
    """Select a scheduled dbt job's models and only the dbt tests attached to them.

    ``build_dbt_asset_selection`` resolves checks from dbt's eager selection, so
    a test attached to an unselected model comes along when any of its parents
    is selected. dagster-dbt then names that test in ``--select``, and
    ``_stale_descendant_test_args`` keeps every selected check, so the job runs
    it against a table it does not build.

    ``materializable()`` keeps the assets and takes AssetSelection's default
    check rule, the checks targeting those assets. Intersecting it with the dbt
    selection adds no non-dbt check to the job. The tests dropped here reach
    dbt's indirect selection instead, where ``_stale_descendant_test_args`` can
    exclude them (in production, only those attached to a descendant of a
    selected model).

    :param dbt_assets: the Trino dbt project's assets.
    :param dbt_select: the dbt selection string for the job's models.
    :returns: the selected dbt models, with the dbt tests attached to them.
    :rtype: AssetSelection
    """
    models = build_dbt_asset_selection([dbt_assets], dbt_select=dbt_select)
    return models & models.materializable()


def sync_and_stage_target(
    group_name: str, excluded_checks: Iterable[AssetChecksDefinition]
) -> AssetSelection:
    """Select an Airbyte group and its children, for its ``sync_and_stage_*`` job.

    The raw history snapshots read the raw tables directly, so depth 1 reaches
    them as it does staging. They are left to dbt_automation_sensor instead: it
    runs them once per change to raw whichever loader made it, and a run from
    this job would not clear the sensor's pending upstream change, so each sync
    would snapshot twice.

    ``excluded_checks`` are subtracted after ``required_multi_asset_neighbors``,
    which selects every check on the assets it resolves and so would bring a
    check subtracted inside it back.

    :param group_name: the Airbyte group.
    :param excluded_checks: checks on the group's assets that another
        mechanism runs (the per-unit load guards on a cut-over unit's tables,
        which a paused connection can still declare).
    :returns: the job's selection.
    :rtype: AssetSelection
    """
    return (
        AssetSelection.groups(group_name).downstream(depth=1, include_self=True)
        - AssetSelection.groups(RAW_HISTORY_GROUP)
    ).required_multi_asset_neighbors() - AssetSelection.checks(*excluded_checks)


def learn_integrations_qa_target(dbt_assets: AssetsDefinition) -> AssetSelection:
    """learn_integrations_qa_job's selection.

    QA's copies of the tables this job does not build are missing or years old,
    and five tests attached to them failed every attempt on 2026-11-02 with
    every model built, until ``dbt_job_target`` left them out (#3237).

    :param dbt_assets: the Trino dbt project's assets.
    :returns: the qa_scheduled models and their upstream dbt models, with the
        dbt tests attached to those models.
    :rtype: AssetSelection
    """
    return dbt_job_target(dbt_assets, "+tag:qa_scheduled")
