"""Keep the image's Gunicorn defaults and forward Docker signals by exec."""
import os

arguments = ["gunicorn", "--bind", os.getenv("SUPERSET_BIND_ADDRESS", "0.0.0.0") + ":" + os.getenv("SUPERSET_PORT", "8088")]
for flag, variable, default in [
    ("--access-logfile", "ACCESS_LOG_FILE", "-"),
    ("--error-logfile", "ERROR_LOG_FILE", "-"),
    ("--workers", "SERVER_WORKER_AMOUNT", "1"),
    ("--worker-class", "SERVER_WORKER_CLASS", "gthread"),
    ("--threads", "SERVER_THREADS_AMOUNT", "20"),
    ("--timeout", "GUNICORN_TIMEOUT", "60"),
    ("--keep-alive", "GUNICORN_KEEPALIVE", "2"),
    ("--max-requests", "WORKER_MAX_REQUESTS", "0"),
    ("--max-requests-jitter", "WORKER_MAX_REQUESTS_JITTER", "0"),
    ("--limit-request-line", "SERVER_LIMIT_REQUEST_LINE", "0"),
    ("--limit-request-field_size", "SERVER_LIMIT_REQUEST_FIELD_SIZE", "0"),
]:
    arguments.extend([flag, os.getenv(variable, default)])
arguments.append(os.environ["FLASK_APP"])
os.execvp(arguments[0], arguments)
