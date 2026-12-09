"""Feedback EarthRanger users give on an event, as OlmoEarth's prediction feedback.

Studio's Land Change page asks "Is this prediction correct?" and saves the answer
through the prediction-feedback API: a rating, and a comment whose first lines are
the "what's wrong" options picked. Feedback given in EarthRanger is saved the same
way, so it reads the same in OlmoEarth wherever it came from.

The answer is read from three fields of the event's form (FEEDBACK_FIELDS). Choice
values are matched without regard to case, so a dropdown or a text field works.
"""

import hashlib
import json
from dataclasses import dataclass
from typing import Optional

from shapely.geometry import shape

# The event form's fields, by what they hold.
CORRECT_FIELD = "oe_feedback_correct"
ISSUES_FIELD = "oe_feedback_issues"
COMMENT_FIELD = "oe_feedback_comment"
FEEDBACK_FIELDS = (CORRECT_FIELD, ISSUES_FIELD, COMMENT_FIELD)
# The fields as an unanswered form has them; an update to a newer detection sets them so.
ANSWER_CLEARED = {CORRECT_FIELD: "", ISSUES_FIELD: [], COMMENT_FIELD: ""}

# As Studio saves them (services/studio/ui/src/landChange/feedback.ts).
RATINGS = {"yes": 1, "partly": 0, "no": -1}
# Each "what's wrong" option, and the comment line Studio saves for it.
ISSUE_LINES = {
    "no change occurred": "Nothing changed here (false alarm)",
    "incorrect change type": "Wrong type of change",
    "incorrect land cover": "Wrong land cover",
    "incorrect dates": "Wrong dates",
}
# Marks the comment as written in EarthRanger.
COMMENT_PREFIX = "From EarthRanger · "


@dataclass(frozen=True)
class Feedback:
    """One event's answer, ready to send to OlmoEarth."""

    # The EarthRanger event the answer was given on.
    event_id: str
    # The detection it judges: the one the event last showed.
    prediction_id: str
    body: dict

    @property
    def fingerprint(self) -> str:
        """Changes whenever the answer does, so an unchanged one is not sent again."""
        return hashlib.sha256(json.dumps(self.body, sort_keys=True).encode()).hexdigest()


def _issues(value) -> list[str]:
    """The "what's wrong" options picked: a list from a multi-select, or a text of
    options separated by commas or new lines."""
    if isinstance(value, str):
        value = value.replace("\n", ",").split(",")
    if not isinstance(value, list):
        return []
    picked = {str(item).strip().lower() for item in value}
    # In Studio's order, whatever order they were picked in.
    return [line for label, line in ISSUE_LINES.items() if label in picked]


def feedback_from_event(event: dict) -> Optional[Feedback]:
    """The OlmoEarth feedback an EarthRanger event holds, or None without an answer.

    ``event`` is the event as EarthRanger keeps it: its ``id``, ``event_details``
    (the form's fields and what the connector sent) and its polygon, as a GeoJSON
    geometry or Feature under ``geometry``.
    """
    details = event.get("event_details") or {}
    rating = RATINGS.get(str(details.get(CORRECT_FIELD) or "").strip().lower())
    if rating is None:
        return None
    prediction_id = details.get("prediction_id")
    geometry = event.get("geometry") or {}
    if event.get("id") is None:
        return None
    geometry = geometry.get("geometry", geometry) if geometry.get("type") == "Feature" else geometry
    if not prediction_id or not geometry:
        return None
    point = shape(geometry).representative_point()
    # A Yes keeps only the comment, as in Studio.
    lines = [] if rating == 1 else _issues(details.get(ISSUES_FIELD))
    comment = " ".join(str(details.get(COMMENT_FIELD) or "").split())
    if comment:
        lines.append(COMMENT_PREFIX + comment)
    return Feedback(
        event_id=str(event["id"]),
        prediction_id=str(prediction_id),
        body={
            "prediction_id": str(prediction_id),
            "prediction_results_feature_id": details.get("feature_id"),
            "geom": f"POINT ({point.x:.6f} {point.y:.6f})",
            "rating": rating,
            "comment": "\n".join(lines) or None,
        },
    )
