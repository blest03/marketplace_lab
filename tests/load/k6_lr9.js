/*
 * ЛР9: нагрузочный тест k6.
 * Сценарий: логин (один раз в setup) -> просмотр каталога -> создание заказа.
 * Запуск внутри сети compose:
 *   docker run --rm --network marketplace_lab_marketplace_net \
 *     -v "<project>:/scripts" -w /scripts grafana/k6 run tests/load/k6_lr9.js
 */
import http from 'k6/http';
import { check, sleep } from 'k6';

const BASE = __ENV.BASE_URL || 'http://nginx';

export const options = {
  stages: [
    { duration: '30s', target: 20 },   // разогрев
    { duration: '60s', target: 50 },   // основная нагрузка
    { duration: '30s', target: 100 },  // пик
    { duration: '30s', target: 0 },    // остывание
  ],
  thresholds: {
    http_req_failed: ['rate<0.05'],
    http_req_duration: ['p(95)<5000'],
  },
  summaryTrendStats: ['avg', 'min', 'med', 'p(95)', 'p(99)', 'max'],
};

export function setup() {
  const email = `lr9load_${Date.now()}_${Math.floor(Math.random() * 1e6)}@example.com`;
  const headers = { 'Content-Type': 'application/json' };
  const reg = http.post(`${BASE}/api/auth/register`,
    JSON.stringify({ email, password: 'secret123', role: 'admin' }), { headers });
  const login = http.post(`${BASE}/api/auth/login`,
    JSON.stringify({ email, password: 'secret123' }), { headers });
  if (login.status !== 200) {
    throw new Error(`setup login failed: ${login.status} ${login.body}`);
  }
  return { token: login.json('access_token'), email };
}

export default function (data) {
  const headers = {
    'Content-Type': 'application/json',
    'Authorization': `Bearer ${data.token}`,
  };

  const catalog = http.get(`${BASE}/api/catalog/products?limit=5`, { headers });
  check(catalog, { 'catalog 200': (r) => r.status === 200 });

  const productId = catalog.json('data[0].id');
  const price = catalog.json('data[0].price');
  if (productId === undefined || price === undefined) {
    return;
  }

  const payload = JSON.stringify({
    userId: 'load-user',                 // role=admin — проверка userId обходится
    items: [{ productId: Number(productId), quantity: 1 }],
    totalAmount: Number(price),
    forceFailure: false,
  });
  const order = http.post(`${BASE}/api/orders/orders`, payload, { headers });
  check(order, { 'order created 201': (r) => r.status === 201 });

  sleep(1);
}
