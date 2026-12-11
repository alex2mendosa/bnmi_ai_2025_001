"""
OpenAI error handling for osint_agent: classify every OpenAI error and retry the temporary ones.

Why: the OpenAI client alone retried 3 times within ~3 s, too short for a rate limit (prod test
2026-11-09: LUKOIL failed on an APISIX 429). Billing errors must stop the run, not be retried.

Used by: step_2_osint_agent_aml_summary.py
  - call_openai / acall_openai   wrap every OpenAI call (sync / async). The ONLY retry layer:
                                 the clients are built with max_retries=0 (see Models).
  - classify_openai_error        read by out_of_credits() to decide STOP (whole run stops).

Actions
  STOP          no company can succeed until a person fixes key / billing / setup -> raise, run stops
  RETRY         temporary (rate limit, overload, network) -> wait, try again, then raise
  COMPANY_FAIL  this request only (e.g. input too long) -> raise at once, the company fails
  NOT_OPENAI    not an OpenAI API error (cut-off answer, invalid JSON, our own ValueError)
                -> raise at once, the caller's own handling decides (token-retry loops etc.)

Sources: "doc" = OpenAI error-code page saved in open_ai_error_codes/error_codes_11_10_26.txt,
"guide" = OpenAI rate-limit guide saved in open_ai_error_codes/rate_limits.txt,
"live" = real response tested 2026-11-10, "seen" = our own logs.
An error that matches no rule is never STOP.

Long Retry-After (> MAX_RETRY_AFTER): the whole run STOPS (OpenAIWaitTooLong). Guide: rate limits are per
organization / project, not per request (so every next company hits the same limit); "if a valid server
delay exceeds the ... configured maximum retry delay, stop retrying ... rather than retrying sooner";
"unsuccessful requests contribute to your per-minute limit".
"""
import asyncio
import logging
import math
import random
import time

import openai

logger = logging.getLogger("aml_research")      # same logger as the main script: same file + console

# ── Retry settings ────────────────────────────────────────────────────────────────────────────────
MAX_ATTEMPTS        = 4               # 1 call + 3 retries
BACKOFF_SECONDS     = (10, 30, 60)    # wait before retry 1, 2, 3 when the server sends no Retry-After
MAX_RETRY_AFTER     = 120             # Retry-After above this: do not wait, STOP the run (guide)
JITTER_SECONDS      = 5               # random extra 0-5 s: parallel page summaries do not retry all at once


class OpenAIWaitTooLong(RuntimeError):
    """Raised when OpenAI asks to wait longer than MAX_RETRY_AFTER. classify_openai_error -> STOP."""
    def __init__(self, seconds, label):
        self.seconds = seconds
        self.label = label
        super().__init__(f"OpenAI asks to wait {seconds:g}s (> {MAX_RETRY_AFTER}s max): {label}")

# ── Rules, checked in this order: code -> type -> param -> HTTP status -> Python class ─────────────
BY_CODE = {
    # 429 billing: waiting does not help
    (429, "credit_balance_exhausted"):          ("STOP",  "OPENAI OUT OF CREDITS"),        # doc + live 2026-11-10
    (429, "project_spend_limit_exceeded"):      ("STOP",  "OPENAI PROJECT SPEND LIMIT"),   # doc
    (429, "organization_spend_limit_exceeded"): ("STOP",  "OPENAI ORG SPEND LIMIT"),       # doc
    (429, "organization_usage_limit_exceeded"): ("STOP",  "OPENAI ORG USAGE LIMIT"),       # doc
    (429, "insufficient_quota"):                ("STOP",  "OPENAI OUT OF CREDITS"),        # older code
    # 429 speed: waiting helps
    (429, "slow_down"):                         ("RETRY", "OPENAI SLOW DOWN"),             # doc
    (429, "rate_limit_exceeded"):               ("RETRY", "OPENAI RATE LIMIT"),            # common shape, not in doc
    (429, "RateLimitReached"):                  ("RETRY", "RATE LIMIT (Azure style)"),     # seen (old Azure run)
    # 503
    (503, "server_is_overloaded"):              ("RETRY", "OPENAI MODEL OVERLOADED"),      # doc
}

BY_TYPE = {
    "insufficient_quota":        ("STOP",  "OPENAI OUT OF CREDITS"),   # doc: type of ALL billing errors, also new codes
    "service_unavailable_error": ("RETRY", "OPENAI UNAVAILABLE"),      # doc
}

BY_STATUS = {
    401: ("STOP",         "OPENAI KEY REJECTED"),      # doc: wrong / revoked key, IP not allowed, no organization; live
    403: ("STOP",         "OPENAI ACCESS DENIED"),     # doc: region not supported; also an APISIX refusal
    404: ("STOP",         "OPENAI MODEL NOT FOUND"),   # doc NotFoundError (e.g. retired model)
    429: ("RETRY",        "RATE LIMIT"),               # doc; also the bare APISIX 429 (seen 2026-11-09)
    500: ("RETRY",        "OPENAI SERVER ERROR"),      # doc
    502: ("RETRY",        "GATEWAY ERROR"),            # APISIX / proxy
    503: ("RETRY",        "OPENAI UNAVAILABLE"),       # doc
    504: ("RETRY",        "GATEWAY TIMEOUT"),          # APISIX / proxy
    400: ("COMPANY_FAIL", "OPENAI BAD REQUEST"),       # doc: e.g. input too long for this company
    409: ("COMPANY_FAIL", "OPENAI CONFLICT"),          # doc ConflictError
    422: ("COMPANY_FAIL", "OPENAI UNPROCESSABLE"),     # doc UnprocessableEntityError
}


def _find_openai_error(e):
    """The OpenAI API error inside e (LangChain may wrap it, or our code may re-raise it), or None.
    Prefers an error carrying an HTTP status. Looks up to 5 levels deep."""
    found = None
    for _ in range(5):
        if e is None:
            break
        if isinstance(e, openai.APIStatusError):
            return e
        if isinstance(e, openai.APIError) and found is None:      # connection / timeout: no status
            found = e
        e = e.__cause__ or e.__context__
    return found


def _code_type_param(err):
    """error.code / error.type / error.param from the error, falling back to its raw body.
    The body may be the inner error dict or {"error": {...}} (e.g. after a gateway)."""
    body = getattr(err, "body", None)
    if isinstance(body, dict) and isinstance(body.get("error"), dict):
        body = body["error"]
    if not isinstance(body, dict):
        body = {}
    return (getattr(err, "code", None) or body.get("code"),
            getattr(err, "type", None) or body.get("type"),
            getattr(err, "param", None) or body.get("param"))


def _classify(e):
    """(action, label, rule). rule = which table entry decided, for the log."""
    cur = e
    for _ in range(5):                                                # long Retry-After, possibly wrapped by a node
        if cur is None:
            break
        if isinstance(cur, OpenAIWaitTooLong):
            return ("STOP", f"OPENAI ASKS TO WAIT {cur.seconds:g}s (> {MAX_RETRY_AFTER}s): {cur.label}",
                    f"Retry-After {cur.seconds:g}s > MAX_RETRY_AFTER {MAX_RETRY_AFTER}s")
        cur = cur.__cause__ or cur.__context__

    err = _find_openai_error(e)
    if err is None:
        return "NOT_OPENAI", type(e).__name__, "not an OpenAI API error"

    if isinstance(err, openai.APITimeoutError):                       # doc; checked before its parent class
        return "RETRY", "OPENAI TIMEOUT", "class APITimeoutError"
    if isinstance(err, openai.APIConnectionError):                    # doc; seen ("Connection error.")
        return "RETRY", "OPENAI CONNECTION ERROR", "class APIConnectionError"

    status = getattr(err, "status_code", None)
    code, etype, param = _code_type_param(err)
    detail = f"({status}, code={code}, type={etype})"

    if (status, code) in BY_CODE:
        (action, label), rule = BY_CODE[(status, code)], f"BY_CODE ({status}, {code})"
    elif etype in BY_TYPE:
        (action, label), rule = BY_TYPE[etype], f"BY_TYPE {etype}"
    elif status == 400 and param == "service_tier":                   # doc: project setting -> every call fails
        action, label, rule = "STOP", "OPENAI SERVICE TIER NOT ALLOWED", "400 + param=service_tier"
    elif status in BY_STATUS:
        (action, label), rule = BY_STATUS[status], f"BY_STATUS {status}"
    elif status is not None and status >= 500:
        action, label, rule = "RETRY", "SERVER ERROR", "status >= 500"
    else:
        action, label, rule = "COMPANY_FAIL", "OPENAI ERROR", "no rule matched (default, never STOP)"
    return action, f"{label} {detail}", rule


def classify_openai_error(e):
    """Return (action, label) for any exception. action = STOP | RETRY | COMPANY_FAIL | NOT_OPENAI.
    label is for the log, e.g. 'OPENAI OUT OF CREDITS (429, code=credit_balance_exhausted)'."""
    action, label, _ = _classify(e)
    return action, label


_LOGGED_HEADERS = ("retry-after", "retry-after-ms", "x-request-id",
                   "x-ratelimit-limit-requests", "x-ratelimit-remaining-requests", "x-ratelimit-reset-requests",
                   "x-ratelimit-limit-tokens", "x-ratelimit-remaining-tokens", "x-ratelimit-reset-tokens",
                   "x-ratelimit-limit-project-tokens", "x-ratelimit-remaining-project-tokens",
                   "x-ratelimit-reset-project-tokens", "content-type", "server")


def describe_openai_error(e):
    """Everything we received, for the log: exception chain, rule used, status, code/type/param,
    the response headers that matter (Retry-After, x-ratelimit-*, x-request-id) and the raw body.
    Lets us see afterwards WHY an error was classified as it was, e.g. a bare gateway 429 vs an OpenAI 429."""
    _, _, rule = _classify(e)
    chain, cur = [], e
    for _ in range(5):
        if cur is None:
            break
        chain.append(type(cur).__name__)
        cur = cur.__cause__ or cur.__context__
    parts = [f"rule={rule}", f"exception={' <- '.join(chain)}"]

    err = _find_openai_error(e)
    if err is not None:
        code, etype, param = _code_type_param(err)
        parts.append(f"status={getattr(err, 'status_code', None)} code={code} type={etype} param={param}")
        response = getattr(err, "response", None)
        headers = getattr(response, "headers", None) or {}
        found = [f"{h}={headers.get(h)}" for h in _LOGGED_HEADERS if headers.get(h)]
        parts.append("headers: " + (", ".join(found) if found else "none of the expected"))
        try:
            raw = response.text if response is not None else None
        except Exception:                                             # body not readable (streamed / closed)
            raw = None
        if raw is None:
            parts.append("body=<no response>")
        elif not raw.strip():
            parts.append("body=<EMPTY>")                              # typical for a gateway-generated error
        else:
            parts.append("body=" + " ".join(raw.split())[:400])
    else:
        parts.append(f"message={str(e)[:300]}")
    return " | ".join(parts)


def _retry_after_seconds(e):
    """Seconds from the Retry-After header (retry-after-ms is also read, as the OpenAI SDK does), or None.
    None also for an invalid value (HTTP date, negative, nan, inf). Guide: "follow Retry-After when the header is present
    and contains a valid value. If it's missing or invalid, fall back to exponential backoff with jitter.\""""
    err = _find_openai_error(e)
    response = getattr(err, "response", None)
    headers = getattr(response, "headers", None)
    if not headers:
        return None
    try:
        if headers.get("retry-after-ms"):
            seconds = float(headers["retry-after-ms"]) / 1000
        elif headers.get("retry-after"):
            seconds = float(headers["retry-after"])
        else:
            return None
    except (TypeError, ValueError):            # an HTTP date instead of seconds: use our own backoff
        return None
    return seconds if math.isfinite(seconds) and seconds >= 0 else None


def _should_retry(e, attempt, where):
    """Log the failure; return the seconds to wait, or None if the error must be raised now.
    Raises OpenAIWaitTooLong (-> run STOPS) when the server asks to wait longer than MAX_RETRY_AFTER."""
    action, label = classify_openai_error(e)
    if action == "NOT_OPENAI":
        return None                                                    # caller handles it, no log here
    received = describe_openai_error(e)                                # what we got + which rule decided
    head = f"[openai_retry] {where} | attempt {attempt}/{MAX_ATTEMPTS}"
    if action != "RETRY":
        logger.error(f"{head} | {action}, not retrying: {label} || received: {received}")
        return None
    retry_after = _retry_after_seconds(e)
    if retry_after is not None and retry_after > MAX_RETRY_AFTER:
        logger.error(f"{head} | server asks to wait {retry_after:g}s (> {MAX_RETRY_AFTER}s max), "
                     f"not retrying, run stops: {label} || received: {received}")
        raise OpenAIWaitTooLong(retry_after, label) from e
    if attempt >= MAX_ATTEMPTS:
        logger.error(f"{head} | giving up after {attempt} attempts: {label} || received: {received}")
        return None
    from_header = retry_after is not None
    base = retry_after if from_header else BACKOFF_SECONDS[min(attempt, len(BACKOFF_SECONDS)) - 1]
    wait = round(base + random.uniform(0, JITTER_SECONDS), 1)
    source = f"Retry-After {retry_after:g}s" if from_header else "backoff, no Retry-After"
    logger.warning(f"{head} failed: {label} | retrying in {wait}s ({source}) || received: {received}")
    return wait


def call_openai(fn, where):
    """Run fn() (a sync OpenAI call), retrying temporary errors. Raises the last error otherwise."""
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            result = fn()
        except Exception as e:
            wait = _should_retry(e, attempt, where)
            if wait is None:
                raise
            time.sleep(wait)
        else:
            if attempt > 1:
                logger.info(f"[openai_retry] {where} | succeeded on attempt {attempt}/{MAX_ATTEMPTS}")
            return result


async def acall_openai(fn, where):
    """Async version: fn() must return a NEW coroutine on every call, e.g. lambda: llm.ainvoke(msgs).
    Waits with asyncio.sleep so the other parallel calls keep running."""
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            result = await fn()
        except Exception as e:
            wait = _should_retry(e, attempt, where)
            if wait is None:
                raise
            await asyncio.sleep(wait)
        else:
            if attempt > 1:
                logger.info(f"[openai_retry] {where} | succeeded on attempt {attempt}/{MAX_ATTEMPTS}")
            return result
