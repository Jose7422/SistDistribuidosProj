import http from 'k6/http';
import { check, sleep } from 'k6';

export const options = {
  scenarios: {
    burst_test: {
      executor: 'per-vu-iterations',
      vus: 1,
      iterations: 26, // Fires 26 requests sequentially as fast as possible
      maxDuration: '1m30s',
    },
  },
};

const BASE_URL = 'http://localhost:300080';

export default function () {
  const res = http.get(`${BASE_URL}/api`);

  // Log each iteration's status code (similar to your curl -w "%{http_code}")
  console.log(`Request #${__ITER + 1}: HTTP ${res.status}`);

  if (__ITER < 20) {
    check(res, {
      'Allowed request (200)': (r) => r.status === 200,
    });
  } else {
    check(res, {
      'Rate limited (429)': (r) => r.status === 429,
    });
  }

  // On the final iteration, wait for the window to reset and test recovery
  if (__ITER === 25) {
    console.log('Waiting 60 seconds for rate-limiter window to reset...');
    sleep(60); 

    const recoveryRes = http.get(`${BASE_URL}/api`);
    console.log(`After wait: HTTP ${recoveryRes.status}`);
    check(recoveryRes, {
      'Recovered after wait (200)': (r) => r.status === 200,
    });
  }
}
