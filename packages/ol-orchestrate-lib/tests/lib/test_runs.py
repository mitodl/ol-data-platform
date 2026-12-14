from uuid import uuid4

import dagster as dg
import pytest
from ol_orchestrate.lib.runs import IN_FLIGHT_RUN_STATUSES, no_run_in_flight


def _launch(
    instance: dg.DagsterInstance,
    schedule_name: str,
    status,
    tags: dict[str, str] | None = None,
) -> None:
    instance.add_run(
        dg.DagsterRun(
            job_name="a_job",
            run_id=str(uuid4()),
            status=status,
            tags={"dagster/schedule_name": schedule_name, **(tags or {})},
        )
    )


def _context(instance: dg.DagsterInstance) -> dg.ScheduleEvaluationContext:
    return dg.build_schedule_context(instance=instance)


# add_run refuses a QUEUED run that has no remote job origin, which a test
# instance has no way to give it.
@pytest.mark.parametrize(
    "status",
    sorted(IN_FLIGHT_RUN_STATUSES - {dg.DagsterRunStatus.QUEUED}, key=str),
)
def test_a_run_of_this_schedule_in_flight_skips_the_tick(status) -> None:
    with dg.instance_for_test() as instance:
        _launch(instance, "hourly", status)

        assert no_run_in_flight("hourly")(_context(instance)) is False


@pytest.mark.parametrize(
    "status",
    [dg.DagsterRunStatus.SUCCESS, dg.DagsterRunStatus.FAILURE],
)
def test_a_finished_run_does_not_skip_the_tick(status) -> None:
    with dg.instance_for_test() as instance:
        _launch(instance, "hourly", status)

        assert no_run_in_flight("hourly")(_context(instance)) is True


def test_another_schedules_run_does_not_skip_the_tick() -> None:
    with dg.instance_for_test() as instance:
        _launch(instance, "daily", dg.DagsterRunStatus.STARTED)

        assert no_run_in_flight("hourly")(_context(instance)) is True


def test_a_failed_run_waiting_for_its_retry_skips_the_tick() -> None:
    with dg.instance_for_test() as instance:
        _launch(
            instance,
            "hourly",
            dg.DagsterRunStatus.FAILURE,
            {"dagster/will_retry": "true"},
        )

        assert no_run_in_flight("hourly")(_context(instance)) is False


def test_a_failed_run_whose_retry_launched_does_not_skip_the_tick() -> None:
    with dg.instance_for_test() as instance:
        _launch(
            instance,
            "hourly",
            dg.DagsterRunStatus.FAILURE,
            {"dagster/will_retry": "true", "dagster/auto_retry_run_id": "a-retry"},
        )

        assert no_run_in_flight("hourly")(_context(instance)) is True
