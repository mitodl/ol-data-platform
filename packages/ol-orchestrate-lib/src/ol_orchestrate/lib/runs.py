"""Run-state checks shared by schedules and sensors in every code location."""

from collections.abc import Callable

import dagster as dg

# Runs in these statuses haven't finished yet -- wait rather than deciding.
IN_FLIGHT_RUN_STATUSES = frozenset(
    {
        dg.DagsterRunStatus.QUEUED,
        dg.DagsterRunStatus.NOT_STARTED,
        dg.DagsterRunStatus.STARTING,
        dg.DagsterRunStatus.STARTED,
        dg.DagsterRunStatus.CANCELING,
    }
)


def no_run_in_flight(
    schedule_name: str,
) -> Callable[[dg.ScheduleEvaluationContext], bool]:
    """Return a ``should_execute`` that skips a tick while the last run is going.

    For a run that can outlast the schedule's interval and must not overlap
    itself: an appending load would append the same rows twice from one saved
    cursor, and two dbt builds of one model collide on its ``__dbt_tmp`` table.
    A run_retries retry carries its parent's schedule tag, so it counts too, and
    so does a failed run the retry daemon has yet to relaunch: otherwise a tick
    between the failure and its retry would start a run alongside the retry.

    :param schedule_name: The schedule whose runs to look for, by the
        ``dagster/schedule_name`` tag the daemon puts on them.
    :returns: A predicate for ``ScheduleDefinition(should_execute=...)``.
    :rtype: Callable[[dg.ScheduleEvaluationContext], bool]
    """
    schedule_tag = {"dagster/schedule_name": schedule_name}

    def should_execute(context: dg.ScheduleEvaluationContext) -> bool:
        if context.instance.get_run_records(
            dg.RunsFilter(tags=schedule_tag, statuses=list(IN_FLIGHT_RUN_STATUSES)),
            limit=1,
        ):
            return False
        last_failure = context.instance.get_runs(
            dg.RunsFilter(tags=schedule_tag, statuses=[dg.DagsterRunStatus.FAILURE]),
            limit=1,
        )
        return not (last_failure and last_failure[0].is_complete_and_waiting_to_retry)

    return should_execute
