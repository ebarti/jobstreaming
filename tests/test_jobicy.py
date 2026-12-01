from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from typing import Any

import pytest

from jobstreaming import (
    CompensationInterval,
    ErrorCode,
    ErrorEvent,
    JobEvent,
    JobType,
    MemoryCheckpointStore,
    ProgressEvent,
    SalarySource,
    SearchRequest,
    Site,
    SiteCompleteEvent,
    SiteTerminationReason,
    WarningEvent,
    stream_search,
)
from jobstreaming.jobicy import Jobicy

_CURSOR = "next+page&/="
_NOW = datetime(2026, 3, 15, 12, tzinfo=timezone.utc)


@dataclass
class _Response:
    payload: object
    status_code: int = 200
    headers: dict[str, Any] = field(default_factory=dict)

    def json(self) -> object:
        return self.payload


@dataclass
class _JobicyAPI:
    routes: dict[str | None, _Response] = field(default_factory=dict)
    calls: list[dict[str, str | int]] = field(default_factory=list)
    now: datetime = _NOW


@pytest.fixture
def jobicy_api(monkeypatch: pytest.MonkeyPatch) -> _JobicyAPI:
    api = _JobicyAPI()
    api.routes["locations"] = _Response(
        {
            "locations": [
                {"geoName": "Spain", "geoSlug": "spain"},
                {"geoName": "Europe", "geoSlug": "europe"},
                {"geoName": "EMEA", "geoSlug": "emea"},
                {"geoName": "Anywhere", "geoSlug": "anywhere"},
            ]
        }
    )

    class Session:
        def __init__(self, **options: object) -> None:
            self.headers = {}
            assert options["verify"] is True
            assert options["allow_redirects"] is False

        def request(
            self,
            method: str,
            url: str,
            *,
            params: dict[str, str | int],
            **options: Any,
        ) -> _Response:
            assert method == "GET"
            assert url == "https://jobicy.com/api/jobs"
            assert self.headers["Accept"] == "application/json"
            headers = self.headers | (options.get("headers") or {})
            assert all(name.casefold() != "authorization" for name in headers)
            api.calls.append(dict(params))
            key = params.get("get") or params.get("cursor")
            return api.routes[str(key) if key else None]

        def clear_cookies(self) -> None:
            pass

        def close(self) -> None:
            pass

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return api.now.astimezone(tz)

    monkeypatch.setattr("jobstreaming.transport.httpcloak.Session", Session)
    monkeypatch.setattr("jobstreaming.jobicy.datetime", Clock)
    monkeypatch.setattr(Jobicy, "delay", 0)
    return api


def _listing(job_id: int, **overrides: object) -> dict[str, Any]:
    return {
        "id": job_id,
        "url": f"https://jobicy.com/jobs/{job_id}-security-lead",
        "jobTitle": "Security Lead",
        "companyName": "Example Company",
        "jobDescription": "<p>Lead <strong>security operations</strong>.</p>",
        "jobGeo": "Spain,  Europe",
        "jobTypeSlugs": ["full-time"],
        "jobLevel": "Director",
        "pubDate": "2026-03-15T10:00:00Z",
        "salaryMin": 100_000,
        "salaryMax": 140_000,
        "salaryCurrency": "EUR",
        "salaryPeriod": "yearly",
        **overrides,
    }


def _page(*rows: object, cursor: str | None = None) -> _Response:
    return _Response(
        {
            "success": True,
            "jobs": list(rows),
            "jobCount": len(rows),
            "nextCursor": cursor,
            "hasMore": cursor is not None,
        }
    )


def _search(**options: Any):
    with stream_search(site_name="jobicy", max_retries=0, **options) as stream:
        return list(stream)


@pytest.mark.parametrize(
    ("format_name", "description"),
    [
        ("markdown", "Lead **security operations**."),
        ("html", "<p>Lead <strong>security operations</strong>.</p>"),
        ("plain", "Lead security operations ."),
    ],
)
def test_jobicy_uses_public_filters_and_normalizes_listing(
    jobicy_api: _JobicyAPI, format_name: str, description: str
) -> None:
    jobicy_api.routes[None] = _page(_listing(1))
    events = _search(
        search_term="  security & risk  ",
        location="España, Europe, EMEA, Anywhere, Spain",
        is_remote=True,
        hours_old=6,
        job_type=JobType.FULL_TIME,
        description_format=format_name,
    )

    assert jobicy_api.calls == [
        {"get": "locations"},
        {
            "count": 100,
            "geo": "spain,europe,emea,anywhere",
            "tag": "security & risk",
            "type": "full-time",
        },
    ]
    assert not any(isinstance(event, (WarningEvent, ErrorEvent)) for event in events)
    event = next(event for event in events if isinstance(event, JobEvent))
    assert event.site is Site.JOBICY
    job = event.job
    assert job.id == "1"
    assert job.title == "Security Lead"
    assert job.company_name == "Example Company"
    assert job.job_url == "https://jobicy.com/jobs/1-security-lead"
    assert job.job_url_direct is None
    assert job.description == description
    assert job.is_remote is True
    assert job.location is not None
    assert job.location.display_location() == "Spain, Europe"
    assert job.job_type == (JobType.FULL_TIME,)
    assert job.job_level == "Director"
    assert job.date_posted == date(2026, 3, 15)
    assert job.compensation is not None
    assert job.compensation.min_amount == 100_000
    assert job.compensation.max_amount == 140_000
    assert job.compensation.currency == "EUR"
    assert job.compensation.interval is CompensationInterval.YEARLY
    assert job.salary_source is SalarySource.DIRECT_DATA


def test_jobicy_resumes_after_acknowledged_listing_with_the_same_filters(
    jobicy_api: _JobicyAPI,
) -> None:
    jobicy_api.routes[None] = _page(
        _listing(1), _listing(2), _listing(3), cursor=_CURSOR
    )
    jobicy_api.routes[_CURSOR] = _page(_listing(3), _listing(4))
    request = SearchRequest(
        site_type=(Site.JOBICY,),
        location="Spain",
        search_term="security",
        hours_old=4,
        offset=1,
        results_wanted=None,
        max_pages=2,
    )
    store = MemoryCheckpointStore()

    with stream_search(request, checkpoint_store=store, ack_mode="explicit") as stream:
        first = next(stream)
        assert isinstance(first, JobEvent) and first.job.id == "2"
        stream.ack(first)
        unacknowledged = next(stream)
        assert isinstance(unacknowledged, JobEvent) and unacknowledged.job.id == "3"

    jobicy_api.calls.clear()
    jobicy_api.now += timedelta(days=1)
    with stream_search(request, checkpoint_store=store) as stream:
        events = list(stream)

    assert [event.job.id for event in events if isinstance(event, JobEvent)] == [
        "3",
        "4",
    ]
    params = {"count": 100, "geo": "spain", "tag": "security"}
    assert jobicy_api.calls == [params, {**params, "cursor": _CURSOR}]
    progress = [event.progress for event in events if isinstance(event, ProgressEvent)]
    assert [event.raw_items_seen for event in progress] == [3, 5]
    assert [event.has_more for event in progress] == [True, False]
    completed = next(event for event in events if isinstance(event, SiteCompleteEvent))
    assert completed.reason is SiteTerminationReason.SOURCE_EXHAUSTED


@pytest.mark.parametrize("cursor", [_CURSOR, None])
def test_jobicy_resume_uses_the_acknowledged_page_boundary(
    jobicy_api: _JobicyAPI, cursor: str | None
) -> None:
    jobicy_api.routes[None] = _page(_listing(1), cursor=cursor)
    jobicy_api.routes[_CURSOR] = _page(_listing(2))
    request = SearchRequest(site_type=(Site.JOBICY,), location="Spain")
    store = MemoryCheckpointStore()

    with stream_search(request, checkpoint_store=store, ack_mode="explicit") as stream:
        first = next(stream)
        assert isinstance(first, JobEvent) and first.job.id == "1"
        stream.ack(first)
        progress = next(stream)
        assert isinstance(progress, ProgressEvent)
        stream.ack(progress)

    jobicy_api.calls.clear()
    with stream_search(request, checkpoint_store=store) as stream:
        events = list(stream)

    assert [event.job.id for event in events if isinstance(event, JobEvent)] == (
        ["2"] if cursor else []
    )
    assert jobicy_api.calls == (
        [{"count": 100, "geo": "spain", "cursor": cursor}] if cursor else []
    )
    completed = next(event for event in events if isinstance(event, SiteCompleteEvent))
    assert completed.reason is SiteTerminationReason.SOURCE_EXHAUSTED


def test_jobicy_skips_unusable_listings_and_filters_by_publication_time(
    jobicy_api: _JobicyAPI,
) -> None:
    jobicy_api.routes[None] = _page(
        _listing(1, pubDate="2026-03-15T06:59:59Z"),
        _listing(2, pubDate="2026-03-15T12:01:00Z"),
        _listing(3, pubDate="2026-03-15T10:00:00"),
        _listing(4, url="https://jobicy.com@example.invalid/jobs/4"),
        _listing(5, jobTitle=" "),
        _listing(6, salaryMin=150_000),
        {"id": True},
        None,
        cursor=_CURSOR,
    )
    jobicy_api.routes[_CURSOR] = _page(_listing(7, pubDate="2026-03-15T08:00:00+01:00"))

    events = _search(hours_old=5)

    jobs = [event.job for event in events if isinstance(event, JobEvent)]
    assert [job.id for job in jobs] == ["6", "7"]
    assert jobs[0].compensation is None
    assert jobicy_api.calls == [{"count": 100}, {"count": 100, "cursor": _CURSOR}]


@pytest.mark.parametrize(
    ("options", "reason"),
    [
        ({"max_pages": 1}, SiteTerminationReason.PAGE_LIMIT),
        ({"results_wanted": 1}, SiteTerminationReason.RESULT_LIMIT),
        ({"hours_old": 192}, SiteTerminationReason.PROVIDER_LIMIT),
    ],
)
def test_jobicy_reports_the_bound_that_stopped_search(
    jobicy_api: _JobicyAPI, options: dict[str, int], reason: SiteTerminationReason
) -> None:
    jobicy_api.routes[None] = _page(_listing(1), _listing(2), cursor=_CURSOR)
    jobicy_api.routes[_CURSOR] = _page()

    events = _search(**({"results_wanted": None} | options))

    completed = next(event for event in events if isinstance(event, SiteCompleteEvent))
    assert completed.reason is reason
    assert len(jobicy_api.calls) == (
        2 if reason is SiteTerminationReason.PROVIDER_LIMIT else 1
    )
    if reason is SiteTerminationReason.PROVIDER_LIMIT:
        assert any(
            isinstance(event, WarningEvent) and "seven days" in event.message
            for event in events
        )


def test_jobicy_rejects_an_unknown_geo_without_broadening(
    jobicy_api: _JobicyAPI,
) -> None:
    events = _search(location="Spain, unknown place")

    assert jobicy_api.calls == [{"get": "locations"}]
    error = next(event for event in events if isinstance(event, ErrorEvent))
    assert error.code is ErrorCode.INVALID_REQUEST


def test_jobicy_propagates_rate_limit_and_retry_after(jobicy_api: _JobicyAPI) -> None:
    jobicy_api.routes[None] = _Response(
        None, status_code=429, headers={"retry-after": ["8"]}
    )

    events = _search()

    error = next(event for event in events if isinstance(event, ErrorEvent))
    assert error.code is ErrorCode.RATE_LIMITED
    assert error.retryable is True
    assert error.retry_after == 8


@pytest.mark.parametrize("repeat_cursor", [False, True])
def test_jobicy_does_not_report_exhaustion_on_bad_continuations(
    jobicy_api: _JobicyAPI, repeat_cursor: bool
) -> None:
    jobicy_api.routes[None] = _page(_listing(1), cursor=_CURSOR)
    jobicy_api.routes[_CURSOR] = (
        _page(cursor=_CURSOR) if repeat_cursor else _Response(None, status_code=400)
    )

    events = _search()

    error = next(event for event in events if isinstance(event, ErrorEvent))
    assert error.code is (
        ErrorCode.ADAPTER_FAILURE if repeat_cursor else ErrorCode.CURSOR_EXPIRED
    )
    assert error.reset_checkpoint is not repeat_cursor
    assert not any(isinstance(event, SiteCompleteEvent) for event in events)


def test_jobicy_rejects_a_malformed_page(jobicy_api: _JobicyAPI) -> None:
    jobicy_api.routes[None] = _Response(
        {
            "success": True,
            "jobs": [],
            "jobCount": 0,
            "hasMore": True,
            "nextCursor": None,
        }
    )

    events = _search()

    error = next(event for event in events if isinstance(event, ErrorEvent))
    assert error.code is ErrorCode.ADAPTER_FAILURE
    assert not any(isinstance(event, SiteCompleteEvent) for event in events)
