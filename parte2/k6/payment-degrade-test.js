import http from 'k6/http';
import { check } from 'k6';
import { Counter } from 'k6/metrics';
import { uuidv4 } from 'https://jslib.k6.io/k6-utils/1.4.0/index.js';

// ---------------------------------------------------------------------------
// Configuração (podes sobrepor com -e VARIAVEL=valor)
// ---------------------------------------------------------------------------
const ORDER_URL ='http://localhost:3021';
const PAYMENT_URL =  'http://localhost:3040';

// FAULT_MODE: "error" -> 80% de HTTP 500 | "delay" -> atraso de 10 s
const FAULT_MODE = 'error';

const RATE = 50;               
const TOTAL = '6m';            
const DEGRADE_AT = '2m';       
const RESTORE_AT = '4m';       
const DEGRADE_START_S = 120;   
const DEGRADE_END_S = 240;

const JSON_H = { headers: { 'Content-Type': 'application/json' } };

const FAULTS = {
  error: { errorRate: 80, latencyMs: 0 },
  delay: { errorRate: 0, latencyMs: 10000 },
};

if (!FAULTS[FAULT_MODE]) {
  throw new Error(`FAULT_MODE inválido: "${FAULT_MODE}". Usa "error" ou "delay".`);
}

// Métricas e opções
const ordersByStatus = new Counter('orders_by_status');

export const options = {
  scenarios: {
    load: {
      executor: 'constant-arrival-rate',
      rate: RATE,
      timeUnit: '1s',
      duration: TOTAL,
      preAllocatedVUs: 200,
      maxVUs: 1000, // folga: com atraso de 10 s os VUs ficam presos
      exec: 'createOrder',
    },
    degrade: {
      executor: 'per-vu-iterations',
      vus: 1,
      iterations: 1,
      startTime: DEGRADE_AT,
      exec: 'startFault',
    },
    restore: {
      executor: 'per-vu-iterations',
      vus: 1,
      iterations: 1,
      startTime: RESTORE_AT,
      exec: 'stopFault',
    },
  },
  thresholds: {
    // Antes da degradação o sistema deve estar saudável
    'http_req_duration{phase:before}': ['p(95)<500'],
    // Com o circuito aberto a falha rápida mantém a latência baixa
    // (ajusta conforme o timeout/fallback do order)
    'http_req_duration{phase:degraded}': ['p(95)<3500'],
    // Após o restauro a latência deve voltar ao normal
    'http_req_duration{phase:after}': ['p(95)<500'],
  },
};

// ---------------------------------------------------------------------------
// Ciclo de vida
// ---------------------------------------------------------------------------
function setFaults(cfg) {
  return http.post(
    `${PAYMENT_URL}/payments/configure-faults`,
    JSON.stringify(cfg),
    JSON_H,
  );
}

export function setup() {
  // Garante que o Payment começa sem falhas
  const r = setFaults({ errorRate: 0, latencyMs: 0 });
  check(r, { 'payment limpo no início': (x) => x.status === 200 });
  return { startedAt: Date.now() };
}

export function teardown() {
  // Segurança: se o teste for interrompido, não deixa o Payment degradado
  setFaults({ errorRate: 0, latencyMs: 0 });
}

function phaseOf(startedAt) {
  const elapsed = (Date.now() - startedAt) / 1000;
  if (elapsed < DEGRADE_START_S) return 'before';
  if (elapsed < DEGRADE_END_S) return 'degraded';
  return 'after';
}

// ---------------------------------------------------------------------------
// Cenário de carga: POST /orders
// ---------------------------------------------------------------------------
export function createOrder(data) {
  const phase = phaseOf(data.startedAt);

  const payload = JSON.stringify({
  customer_id: `cust-${__VU}`,
  event_id: 'event-001',
  quantity: 1,
  total_amount: 5.0,
  email: `user${__VU}@example.com`,
  idempotency_key: uuidv4(),
    });

  const res = http.post(`${ORDER_URL}/orders`, payload, {
    ...JSON_H,
    tags: { phase },
    timeout: '15s', // deixa o order decidir; o k6 não deve cortar antes
  });

  ordersByStatus.add(1, { phase, status: String(res.status) });

  check(res, {
    'pedido aceite (2xx)': (r) => r.status >= 200 && r.status < 300,
  }, { phase });
}

// ---------------------------------------------------------------------------
// Cenários de injeção de falhas
// ---------------------------------------------------------------------------
export function startFault() {
  const cfg = FAULTS[FAULT_MODE];
  const r = setFaults(cfg);
  console.log(`[${new Date().toISOString()}] FALHA ATIVADA (${FAULT_MODE}): ${JSON.stringify(cfg)}`);
  check(r, { 'fault ativado': (x) => x.status === 200 });
}

export function stopFault() {
  const r = setFaults({ errorRate: 0, latencyMs: 0 });
  console.log(`[${new Date().toISOString()}] FALHA REMOVIDA`);
  check(r, { 'fault removido': (x) => x.status === 200 });
}