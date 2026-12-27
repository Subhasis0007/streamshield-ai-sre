import http from 'k6/http';
import { check } from 'k6';
export const options = { vus: 20, duration: '30s',
  thresholds: { http_req_duration: ['p(95)<500'], http_req_failed: ['rate<0.05'] } };
const base = __ENV.BASE || 'http://127.0.0.1:8080';
export default function () {
  const svc = ['playback-api','recommendation','streaming-gateway'][__VU % 3];
  const r = http.get(`${base}/svc/${svc}`);
  check(r, { 'status 200': (x) => x.status === 200 });
}
