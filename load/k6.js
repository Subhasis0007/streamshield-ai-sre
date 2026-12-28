import http from 'k6/http';
import { check } from 'k6';
// Thresholds asserted in CI from the summary JSON (p95<500ms, failed<5%, count>500)
export const options = { vus: 20, duration: '30s' };
const base = __ENV.BASE || 'http://127.0.0.1:8080';
export default function () {
  const svc = ['playback-api','recommendation','streaming-gateway'][__VU % 3];
  const r = http.get(`${base}/svc/${svc}`);
  check(r, { 'status 200': (x) => x.status === 200 });
}
