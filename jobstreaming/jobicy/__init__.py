from __future__ import annotations

import math
from datetime import datetime, timedelta, timezone
from typing import Any
from urllib.parse import urlsplit

from jobstreaming.context import ScrapeContext
from jobstreaming.events import SiteTerminationReason
from jobstreaming.exception import (
    AdapterFailureError,
    CursorExpiredError,
    InvalidRequestError,
    error_for_http_status,
)
from jobstreaming.model import (
    AdapterCapabilities,
    Compensation,
    CompensationInterval,
    DescriptionFormat,
    JobPost,
    JobResponse,
    JobType,
    Location,
    Resumable,
    ResumeGranularity,
    SalarySource,
    Scraper,
    SearchFilter,
    SearchRequest,
    Site,
)
from jobstreaming.util import create_session, markdown_converter, plain_converter

_API_URL = "https://jobicy.com/api/jobs"
_PAGE_SIZE = 100
_FEED_HOURS = 7 * 24
_JOB_TYPES = {
    "full-time": JobType.FULL_TIME,
    "part-time": JobType.PART_TIME,
    "contract": JobType.CONTRACT,
    "internship": JobType.INTERNSHIP,
}
_TYPE_SLUGS = {job_type: slug for slug, job_type in _JOB_TYPES.items()}
_LOCATION_ALIASES = {
    "es": "spain",
    "españa": "spain",
    "gb": "uk",
    "united kingdom": "uk",
    "us": "usa",
    "united states": "usa",
    "worldwide": "anywhere",
}


class Jobicy(Scraper):
    """Stream remote jobs from Jobicy's public, unauthenticated API."""

    delay = 1.0
    capabilities = AdapterCapabilities(
        filters=frozenset(
            {
                SearchFilter.SEARCH_TERM,
                SearchFilter.LOCATION,
                SearchFilter.IS_REMOTE,
                SearchFilter.JOB_TYPE,
                SearchFilter.HOURS_OLD,
                SearchFilter.OFFSET,
                SearchFilter.DESCRIPTION_FORMAT,
            }
        ),
        supported_job_types=frozenset(_TYPE_SLUGS),
        resume=Resumable(granularity=ResumeGranularity.CURSOR),
    )

    def __init__(
        self,
        proxies: list[str] | str | None = None,
        ca_cert: str | None = None,
        user_agent: str | None = None,
    ) -> None:
        super().__init__(Site.JOBICY, proxies, ca_cert, user_agent)
        self.session = self.track_transport(
            create_session(
                proxies=proxies,
                ca_cert=ca_cert,
                clear_cookies=True,
                allow_redirects=False,
            )
        )
        self.session.headers["Accept"] = "application/json"
        if user_agent:
            self.session.headers["User-Agent"] = user_agent

    def scrape(
        self, scraper_input: SearchRequest, context: ScrapeContext | None = None
    ) -> JobResponse:
        request = scraper_input
        context = ScrapeContext.local(self.site, request, context)
        if not context.should_continue:
            return JobResponse()

        state = context.resume_state
        page = int(state.get("page", 1))
        cursor = state.get("cursor")
        raw_seen = int(state.get("raw_seen", 0))
        as_of = (
            datetime.fromisoformat(state["as_of"])
            if "as_of" in state
            else datetime.now(timezone.utc)
        )
        hours = request.hours_old
        exhausted = SiteTerminationReason.SOURCE_EXHAUSTED
        cutoff = None
        if hours is not None:
            cutoff = as_of - timedelta(hours=min(hours, _FEED_HOURS))
            if hours > _FEED_HOURS:
                exhausted = SiteTerminationReason.PROVIDER_LIMIT
                context.emit_warning("Jobicy's public feed covers the last seven days")

        if page > 1 and cursor is None:
            context.mark_termination(exhausted)
            return JobResponse()
        if page > request.max_pages:
            context.mark_termination(SiteTerminationReason.PAGE_LIMIT)
            return JobResponse()

        geo = state.get("geo")
        if "geo" not in state and request.location and request.location.strip():
            geo = self._resolve_location(request.location, request.request_timeout)
            if not context.wait(self.delay):
                return JobResponse()

        params: dict[str, str | int] = {"count": _PAGE_SIZE}
        if geo:
            params["geo"] = geo
        if tag := _text(request.search_term):
            params["tag"] = tag
        if request.job_type in _TYPE_SLUGS:
            params["type"] = _TYPE_SLUGS[request.job_type]

        emitted: list[JobPost] = []
        visited_cursors: set[str] = set()
        state = {
            "page": page,
            "cursor": cursor,
            "raw_seen": raw_seen,
            "geo": geo,
            "as_of": as_of.isoformat(),
        }

        while context.should_continue:
            if cursor is not None:
                visited_cursors.add(cursor)
                params["cursor"] = cursor
            payload = self._get_json(params, request.request_timeout)
            rows, cursor = _read_page(payload)
            if cursor in visited_cursors:
                raise AdapterFailureError("Jobicy repeated a continuation cursor")

            for row in rows[max(0, request.offset - raw_seen) :]:
                if not context.should_continue:
                    return JobResponse(jobs=emitted)
                job = _read_job(row, request.description_format, cutoff, as_of, context)
                # Keep the current cursor until the whole page has been delivered.
                if job is not None and context.emit_job(job, state):
                    emitted.append(job)

            if context.cancelled:
                break
            raw_seen += len(rows)
            if cursor is None:
                context.mark_termination(exhausted)
            elif page >= request.max_pages:
                context.mark_termination(SiteTerminationReason.PAGE_LIMIT)
            state = {**state, "page": page + 1, "cursor": cursor, "raw_seen": raw_seen}
            context.emit_progress(
                state,
                completed_units=page,
                raw_items_seen=raw_seen,
                has_more=cursor is not None,
            )
            if not context.should_continue or not context.wait(self.delay):
                break
            page += 1

        return JobResponse(jobs=emitted)

    def _get_json(self, params: dict[str, str | int], timeout: float) -> dict[str, Any]:
        response = self.session.get(_API_URL, params=params, timeout=timeout)
        status = response.status_code
        if status == 400 and "cursor" in params:
            raise CursorExpiredError("Jobicy rejected the continuation cursor")
        if status != 200:
            raise error_for_http_status(
                "Jobicy",
                status,
                cursor_active="cursor" in params,
                retry_after=response.headers.get("Retry-After"),
            )
        try:
            payload = response.json()
        except ValueError:
            raise AdapterFailureError("Jobicy returned invalid JSON") from None
        if not isinstance(payload, dict):
            raise AdapterFailureError("Jobicy returned an invalid response object")
        return payload

    def _resolve_location(self, location: str, timeout: float) -> str:
        payload = self._get_json({"get": "locations"}, timeout)
        locations = payload.get("locations")
        if not isinstance(locations, list):
            raise AdapterFailureError("Jobicy returned an invalid location taxonomy")
        labels: dict[str, str] = {}
        for item in locations:
            if isinstance(item, dict) and (slug := _text(item.get("geoSlug"))):
                labels[slug.casefold()] = slug
                if name := _text(item.get("geoName")):
                    labels[name.casefold()] = slug
        if not labels:
            raise AdapterFailureError("Jobicy returned an empty location taxonomy")
        for alias, slug in _LOCATION_ALIASES.items():
            if slug in labels:
                labels.setdefault(alias, labels[slug])

        query = location.strip().casefold()
        regions = (
            [query] if query in labels else [part.strip() for part in query.split(",")]
        )
        if not all(region in labels for region in regions):
            raise InvalidRequestError(
                "Jobicy location must use supported countries or remote eligibility regions"
            )
        return ",".join(dict.fromkeys(labels[region] for region in regions))


def _read_page(payload: dict[str, Any]) -> tuple[list[object], str | None]:
    rows = payload.get("jobs")
    count = payload.get("jobCount")
    cursor = payload.get("nextCursor")
    has_next_page = cursor is not None
    if (
        payload.get("success") is not True
        or not isinstance(rows, list)
        or type(count) is not int
        or count != len(rows)
        or count > _PAGE_SIZE
        or "nextCursor" not in payload
        or (cursor is not None and (not isinstance(cursor, str) or not cursor.strip()))
        or payload.get("hasMore") is not has_next_page
    ):
        raise AdapterFailureError("Jobicy returned an invalid jobs feed page")
    return rows, cursor


def _text(value: object) -> str | None:
    if isinstance(value, str):
        return value.strip() or None
    return None


def _read_job(
    row: object,
    description_format: DescriptionFormat,
    cutoff: datetime | None,
    as_of: datetime,
    context: ScrapeContext,
) -> JobPost | None:
    if not isinstance(row, dict):
        return None
    job_id = row.get("id")
    if (
        type(job_id) is not int
        or job_id <= 0
        or context.already_seen_identity(str(job_id))
    ):
        return None
    title = _text(row.get("jobTitle"))
    url = _text(row.get("url"))
    if not title or not url or not url.startswith("https://"):
        return None
    try:
        parts = urlsplit(url)
    except ValueError:
        return None
    if (
        parts.netloc.lower() not in ("jobicy.com", "www.jobicy.com")
        or not parts.path.startswith("/jobs/")
        or parts.path == "/jobs/"
    ):
        return None

    posted = _publication_time(row.get("pubDate"))
    if cutoff is not None and (posted is None or not cutoff <= posted <= as_of):
        return None
    description = _text(row.get("jobDescription"))
    if description_format is DescriptionFormat.MARKDOWN:
        description = markdown_converter(description)
    elif description_format is DescriptionFormat.PLAIN:
        description = plain_converter(description)

    geo = _text(row.get("jobGeo"))
    slugs = row.get("jobTypeSlugs")
    job_types = (
        tuple(
            dict.fromkeys(
                _JOB_TYPES[slug]
                for slug in slugs
                if isinstance(slug, str) and slug in _JOB_TYPES
            )
        )
        if isinstance(slugs, list)
        else ()
    )
    compensation = _read_compensation(row)
    return JobPost(
        id=str(job_id),
        title=title,
        company_name=_text(row.get("companyName")),
        job_url=url,
        location=Location(country=" ".join(geo.split())) if geo else None,
        description=description,
        job_type=job_types or None,
        job_level=_text(row.get("jobLevel")),
        compensation=compensation,
        salary_source=SalarySource.DIRECT_DATA if compensation else None,
        date_posted=posted.date() if posted else None,
        is_remote=True,
    )


def _publication_time(value: object) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        posted = datetime.fromisoformat(value.replace("Z", "+00:00"))
        return posted.astimezone(timezone.utc) if posted.tzinfo else None
    except (ValueError, OverflowError):
        return None


def _read_compensation(row: dict[str, Any]) -> Compensation | None:
    interval = CompensationInterval.get_interval(_text(row.get("salaryPeriod")))
    currency = _text(row.get("salaryCurrency"))
    if interval is None or currency is None:
        return None
    try:
        return Compensation(
            min_amount=_salary_amount(row.get("salaryMin")),
            max_amount=_salary_amount(row.get("salaryMax")),
            currency=currency,
            interval=interval,
        )
    except (ValueError, OverflowError):
        return None


def _salary_amount(value: object) -> float | None:
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        amount = float(value)
        if math.isfinite(amount):
            return amount
    return None
