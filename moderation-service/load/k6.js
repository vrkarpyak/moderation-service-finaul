import http from 'k6/http';
import { SharedArray } from 'k6/data';
import { Rate, Trend } from 'k6/metrics';

const ids = new SharedArray('items', () => JSON.parse(open('./items.json')));
const base = __ENV.BASE_URL || 'http://localhost:8000';
const rate = Number(__ENV.RATE || 20);
const available = new Rate('available');
const fast = new Rate('within_latency');
const success = new Trend('success_duration', true);

export const options = {
  scenarios: {
    predictions: {
      executor: 'constant-arrival-rate',
      rate,
      timeUnit: '1s',
      duration: __ENV.DURATION || '30s',
      preAllocatedVUs: Math.max(20, Math.ceil(rate * 0.45)),
      maxVUs: Math.max(100, rate * 2),
    },
  },
  summaryTrendStats: ['avg', 'p(50)', 'p(95)', 'p(99)', 'max'],
  // В тегах нет URL с конкретным item_id.
  systemTags: ['status', 'method', 'name', 'scenario', 'expected_response'],
  thresholds: {
    available: ['rate>=0.995'],
    within_latency: ['rate>=0.99'],
    dropped_iterations: ['count==0'],
    http_req_failed: ['rate<=0.005'],
  },
};

export default function () {
  const id = ids[Math.floor(Math.random() * ids.length)];
  const response = http.get(base + '/simple_predict?item_id=' + id, {
    tags: { name: 'GET /simple_predict' }, timeout: '10s',
  });
  const duration = response.timings.duration;
  available.add(response.status > 0 && response.status < 500);
  fast.add(response.status > 0 && duration <= 350);
  if (response.status === 200) success.add(duration);
}
