"""Search Analytics request scope contract (not OAuth scopes)."""
from datetime import date

GSC_SCOPE_CONTRACT = "generativeAi/v1"
TYPES = frozenset({"web", "webMultimodal", "discover", "googleNews", "news", "image", "video"})
AI_DIMENSIONS = frozenset({"date", "page", "country", "device"})


def validate_gsc_options(*, scope="overall", type="web", dimensions=(), filters=(),
                         metrics=None, start_date=None, data_state="final", aggregation_type="auto"):
    """Reject unsupported combinations before auth/API calls; return no credentials."""
    if not isinstance(scope, str) or scope not in ("overall", "generativeAi"):
        raise ValueError("GSC scope must be overall or generativeAi (not an OAuth scope)")
    if not isinstance(type, str) or type not in TYPES:
        raise ValueError("Unsupported GSC type")
    if data_state not in ("final", "all", "hourly_all"):
        raise ValueError("Unsupported GSC data_state")
    if aggregation_type not in ("auto", "byPage", "byProperty", "byNewsShowcasePanel"):
        raise ValueError("Unsupported GSC aggregation_type")
    if scope == "generativeAi":
        if type not in ("web", "webMultimodal", "discover"):
            raise ValueError("generativeAi supports web, webMultimodal or discover only")
        if set(dimensions) - AI_DIMENSIONS:
            raise ValueError("generativeAi dimensions must be date/page/country/device; query is unavailable")
        if any(not isinstance(f, dict) or f.get("dimension") not in AI_DIMENSIONS - {"date"} for f in filters or ()):
            raise ValueError("generativeAi filter dimensions must be page/country/device")
        if metrics is not None and set(metrics) - {"clicks", "impressions", "ctr"}:
            raise ValueError("generativeAi metrics must be clicks/impressions/ctr; position is unavailable")
        if start_date is not None and date.fromisoformat(start_date) < date(2026, 5, 18):
            raise ValueError("generativeAi history starts 2026-05-18")
        if data_state == "hourly_all" or aggregation_type == "byNewsShowcasePanel":
            raise ValueError("Unsupported generativeAi data_state/aggregation_type")
