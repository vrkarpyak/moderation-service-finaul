from prometheus_client import Counter, Gauge, Histogram

# Шаг 1–10 мс различает попадания в Redis, 50–350 мс покрывают нагрузочный
# профиль. Оставляем границы для таймаута 3 с, максимума модели 6 с и хвоста.
buckets = (
    0.001,
    0.0025,
    0.005,
    0.01,
    0.025,
    0.05,
    0.1,
    0.15,
    0.2,
    0.25,
    0.3,
    0.35,
    0.4,
    0.5,
    0.75,
    1,
    1.5,
    2,
    2.5,
    3,
    3.5,
    4,
    5,
    6,
    8,
    10,
)
requests = Counter("http_requests_total", "HTTP responses", ["method", "path", "status"])
duration = Histogram(
    "http_request_duration_seconds", "HTTP latency", ["method", "path"], buckets=buckets
)
in_flight = Gauge("http_in_flight_requests", "Requests awaiting response")
predictions = Counter("model_predictions_total", "Model outcomes", ["result"])
model_duration = Histogram(
    "model_prediction_duration_seconds", "Inference latency", buckets=buckets
)
model_in_flight = Gauge("model_in_flight", "Active synchronous inferences")
model_rejected = Counter("model_rejected_total", "Requests rejected before inference")
model_limit = Gauge("model_concurrency_limit", "Model slots, zero disables the limit")
for result in ("violation", "ok", "timeout", "error"):
    predictions.labels(result)

# С первого scrape известна нулевая база для обоих рядов SLO.
for code in ("200", "503"):
    requests.labels("GET", "/simple_predict", code)
duration.labels("GET", "/simple_predict")
