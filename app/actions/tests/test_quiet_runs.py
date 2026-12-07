"""Scheduled monitor runs with nothing to do leave no activity-log entry."""

import pytest

from app.actions.handlers import collect_was_idle, submit_was_idle


@pytest.mark.parametrize(
    "result, idle",
    [
        ({"status": "not_due", "next_prediction_date": "2026-12-07"}, True),
        ({"status": "waiting_for_existing_prediction"}, True),
        ({"status": "already_running"}, True),
        ({"submitted_prediction_id": "p1", "prediction_name": "n"}, False),
        ({"recovered_prediction_id": "p1", "prediction_name": "n"}, False),
    ],
)
def test_submit_is_quiet_only_when_it_submitted_nothing(result, idle):
    assert submit_was_idle(result) is idle


def collected(job_status=None, **counts):
    result = {
        "events_sent": 0,
        "events_updated": 0,
        "events_rejected": 0,
        "thumbnails_attempted": 0,
        "thumbnails_pending": 0,
        "pages_read": 0,
        "known_changes": 12,
        "job": job_status and {"prediction_id": "p1", "status": job_status},
    }
    result.update(counts)
    return result


@pytest.mark.parametrize(
    "result, idle",
    [
        # Nothing active: the last prediction was collected.
        (collected(), True),
        # OlmoEarth is still running the prediction.
        (collected("pending"), True),
        ({"status": "already_running"}, True),
        (collected("collecting", pages_read=5, events_sent=40), False),
        # Its last page: the job completed in this run.
        (collected("complete", pages_read=1), False),
        # The prediction failed or never finished.
        (collected("failed"), False),
        # An outbox page from an earlier run was sent, or thumbnails were retried.
        (collected(events_sent=3), False),
        (collected(events_updated=2), False),
        (collected(events_rejected=1), False),
        (collected(thumbnails_attempted=4, thumbnails_pending=6), False),
    ],
)
def test_collect_is_quiet_only_when_it_did_nothing(result, idle):
    assert collect_was_idle(result) is idle
