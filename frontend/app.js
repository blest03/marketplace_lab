/* АрендаДом — SPA-клиент без сборки.
 * Работает через API Gateway (/api/*), авторизация — JWT в localStorage.
 * Демонстрирует CQRS-поиск, Saga заявки, Circuit Breaker и Event Store.
 */

const TOKEN_KEY = "rental_token";
const state = {
  token: localStorage.getItem(TOKEN_KEY) || null,
  user: null,
  pollTimer: null,
};

const STATUS_LABELS = {
  DOCUMENTS_CHECK: ["Проверка документов", "progress"],
  DOCUMENTS_PENDING: ["Ожидает проверки", "pending"],
  DEPOSIT_PENDING: ["Ожидает депозит", "pending"],
  CONFIRMED: ["Подтверждена", "confirmed"],
  CANCELLED: ["Отменена", "cancelled"],
  REJECTED: ["Отклонена", "rejected"],
};

const LISTING_STATUS = {
  AVAILABLE: ["Доступно", "available"],
  RESERVED: ["Зарезервировано", "reserved"],
  RENTED: ["Сдано", "rented"],
};

const TYPE_LABELS = { apartment: "Квартира", house: "Дом", room: "Комната" };

const STEP_LABELS = {
  APPLICATION_SUBMITTED: "Заявка создана, объявление зарезервировано",
  DOCUMENTS_VERIFIED: "Документы проверены внешним реестром",
  DOCUMENTS_REJECTED: "Документы отклонены",
  DOCUMENTS_PENDING: "Проверка документов приостановлена",
  DEPOSIT_REQUESTED: "Депозит отправлен в платёжный сервис",
  CONFIRMED: "Депозит оплачен, аренда подтверждена",
  COMPENSATED: "Компенсация Saga: объявление возвращено в каталог",
};

/* ---------------- Утилиты ---------------- */
function escapeHtml(value) {
  return String(value ?? "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;")
    .replace(/'/g, "&#039;");
}

function money(value) {
  const n = Number(value || 0);
  return n.toLocaleString("ru-RU") + " ₽";
}

function shortDate(iso) {
  if (!iso) return "—";
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return iso;
  return d.toLocaleString("ru-RU", {
    day: "2-digit", month: "2-digit", hour: "2-digit", minute: "2-digit",
  });
}

function decodeJwt(token) {
  try {
    const payload = token.split(".")[1].replace(/-/g, "+").replace(/_/g, "/");
    return JSON.parse(decodeURIComponent(
      atob(payload).split("").map((c) => "%" + ("00" + c.charCodeAt(0).toString(16)).slice(-2)).join(""),
    ));
  } catch {
    return null;
  }
}

function showToast(message, kind = "") {
  const el = document.getElementById("toast");
  el.textContent = message;
  el.className = "toast " + kind;
  clearTimeout(showToast._timer);
  showToast._timer = setTimeout(() => el.classList.add("hidden"), 4200);
}

function openModal(id) {
  document.getElementById(id).classList.remove("hidden");
  document.body.style.overflow = "hidden";
}

function closeModal(id) {
  document.getElementById(id).classList.add("hidden");
  document.body.style.overflow = "";
}

function closeOnBackdrop(event, id) {
  if (event.target && event.target.id === id) closeModal(id);
}

/* ---------------- API ---------------- */
async function api(path, { method = "GET", body, auth = true } = {}) {
  const headers = { Accept: "application/json" };
  if (body !== undefined) headers["Content-Type"] = "application/json";
  if (auth && state.token) headers.Authorization = "Bearer " + state.token;

  const response = await fetch(path, {
    method,
    headers,
    body: body === undefined ? undefined : JSON.stringify(body),
  });

  let data = null;
  try {
    data = await response.json();
  } catch {
    data = null;
  }

  if (response.status === 401 && auth) {
    clearSession();
    showToast("Сессия истекла — войдите заново", "err");
    openAuth();
    throw new Error("unauthorized");
  }

  if (!response.ok) {
    const detail = data && (data.detail || data.message);
    const text = typeof detail === "string" ? detail
      : detail ? JSON.stringify(detail) : `HTTP ${response.status}`;
    const error = new Error(text);
    error.status = response.status;
    error.data = data;
    throw error;
  }

  return data;
}

/* ---------------- Авторизация ---------------- */
function applySession(token) {
  state.token = token;
  state.user = decodeJwt(token);
  localStorage.setItem(TOKEN_KEY, token);
  renderAccount();
}

function clearSession() {
  state.token = null;
  state.user = null;
  localStorage.removeItem(TOKEN_KEY);
  renderAccount();
}

function renderAccount() {
  const chip = document.getElementById("userChip");
  const loginBtn = document.getElementById("loginBtn");
  const logoutBtn = document.getElementById("logoutBtn");

  if (state.user) {
    const email = state.user.email || "пользователь";
    const roleLabel = state.user.role === "landlord" ? "арендодатель"
      : state.user.role === "admin" ? "администратор" : "арендатор";
    chip.innerHTML = `<span class="avatar">${escapeHtml(email[0] || "U")}</span>` +
      `<span>${escapeHtml(email.split("@")[0])} · ${roleLabel}</span>`;
    chip.classList.remove("hidden");
    loginBtn.classList.add("hidden");
    logoutBtn.classList.remove("hidden");
  } else {
    chip.classList.add("hidden");
    chip.innerHTML = "";
    loginBtn.classList.remove("hidden");
    logoutBtn.classList.add("hidden");
  }
}

function openAuth() {
  openModal("authModal");
}

function switchAuthTab(which) {
  const login = which === "login";
  document.getElementById("tabLogin").classList.toggle("active", login);
  document.getElementById("tabRegister").classList.toggle("active", !login);
  document.getElementById("loginForm").classList.toggle("hidden", !login);
  document.getElementById("registerForm").classList.toggle("hidden", login);
}

async function login(event) {
  event.preventDefault();
  const form = event.target;
  const email = form.email.value.trim();
  const password = form.password.value;
  try {
    const data = await api("/api/auth/login", {
      method: "POST", auth: false, body: { email, password },
    });
    applySession(data.access_token);
    closeModal("authModal");
    showToast("Вы вошли как " + email, "ok");
    await Promise.all([loadStats(), loadApplicationsIfVisible()]);
    if (currentView === "search") await loadListings();
  } catch (e) {
    if (e.message !== "unauthorized") showToast("Не удалось войти: " + e.message, "err");
  }
}

async function register(event) {
  event.preventDefault();
  const form = event.target;
  const email = form.email.value.trim();
  const password = form.password.value;
  const role = form.role.value;
  try {
    await api("/api/auth/register", {
      method: "POST", auth: false, body: { email, password, role },
    });
    const data = await api("/api/auth/login", {
      method: "POST", auth: false, body: { email, password },
    });
    applySession(data.access_token);
    closeModal("authModal");
    showToast("Аккаунт создан. Добро пожаловать!", "ok");
    await Promise.all([loadStats(), loadApplicationsIfVisible()]);
  } catch (e) {
    if (e.message !== "unauthorized") showToast("Ошибка регистрации: " + e.message, "err");
  }
}

function logout() {
  clearSession();
  showToast("Вы вышли из аккаунта");
  showSearch();
}

/* ---------------- Навигация ---------------- */
let currentView = "search";

function setNav(view) {
  currentView = view;
  document.querySelectorAll(".nav-link").forEach((el) => {
    el.classList.toggle("active", el.dataset.nav === view);
  });
}

function showSearch() {
  setNav("search");
  document.getElementById("hero").classList.remove("hidden");
  document.getElementById("searchSection").classList.remove("hidden");
  document.getElementById("statsBar").classList.remove("hidden");
  document.getElementById("applicationsSection").classList.add("hidden");
  document.getElementById("addSection").classList.add("hidden");
  loadStats();
  loadListings();
}

function showApplications() {
  if (!state.token) {
    showToast("Войдите, чтобы увидеть свои заявки");
    openAuth();
    return;
  }
  setNav("applications");
  document.getElementById("hero").classList.add("hidden");
  document.getElementById("searchSection").classList.add("hidden");
  document.getElementById("statsBar").classList.add("hidden");
  document.getElementById("applicationsSection").classList.remove("hidden");
  document.getElementById("addSection").classList.add("hidden");
  loadApplications();
}

function showAddListing() {
  if (!state.token) {
    showToast("Войдите как арендодатель, чтобы сдать жильё");
    openAuth();
    return;
  }
  setNav("add");
  document.getElementById("hero").classList.add("hidden");
  document.getElementById("searchSection").classList.add("hidden");
  document.getElementById("statsBar").classList.add("hidden");
  document.getElementById("applicationsSection").classList.add("hidden");
  document.getElementById("addSection").classList.remove("hidden");

  const isLandlord = ["landlord", "admin"].includes(state.user?.role);
  const submit = document.querySelector("#addListingForm button[type=submit]");
  const hint = document.getElementById("addRoleHint");
  submit.disabled = !isLandlord;
  hint.textContent = isLandlord
    ? "Объявление уйдёт в Kafka и появится в поиске через CQRS-проекцию"
    : "Ваша роль — арендатор. Чтобы публиковать объявления, войдите как арендодатель.";
}

function goHome(event) {
  event.preventDefault();
  showSearch();
}

/* ---------------- Поиск (CQRS read model) ---------------- */
function listingCover(listing) {
  const image = listing.image && listing.image.includes("gradient")
    ? listing.image : "linear-gradient(135deg,#dbeafe,#93c5fd)";
  return `style="background:${escapeHtml(image)}"`;
}

function listingCard(listing) {
  const [statusLabel, statusClass] = LISTING_STATUS[listing.status] || [listing.status, ""];
  return `
    <article class="listing-card" onclick="openListing(${Number(listing.id)})">
      <div class="listing-cover" ${listingCover(listing)}>
        <span class="badge ${statusClass}">${escapeHtml(statusLabel)}</span>
        <span class="price-tag">${money(listing.pricePerMonth)} <small>/мес</small></span>
      </div>
      <div class="listing-body">
        <h3>${escapeHtml(listing.title)}</h3>
        <div class="listing-meta">
          <span>${escapeHtml(TYPE_LABELS[listing.type] || listing.type)}</span>
          <span>${escapeHtml(listing.rooms)} комн.</span>
          <span>${escapeHtml(listing.area)} м²</span>
        </div>
        <div class="listing-meta">
          <span>${escapeHtml(listing.city)}${listing.district ? ", " + escapeHtml(listing.district) : ""}</span>
        </div>
        <div class="listing-foot">
          <span>Депозит: ${money(listing.deposit)}</span>
          <span>${escapeHtml(listing.address || "")}</span>
        </div>
      </div>
    </article>`;
}

async function loadStats() {
  try {
    const summary = await api("/api/analytics/summary", { auth: false });
    document.getElementById("statListings").textContent = summary.totalListings ?? "—";
    document.getElementById("statApplications").textContent = summary.totalApplications ?? "—";
    document.getElementById("statConfirmed").textContent = summary.confirmedApplications ?? "—";
    document.getElementById("statDeposits").textContent = money(summary.totalDepositPaid ?? 0);
  } catch {
    /* аналитика может быть ещё не готова */
  }
}

async function loadListings() {
  const grid = document.getElementById("listingGrid");
  const meta = document.getElementById("resultsMeta");
  const empty = document.getElementById("emptyState");
  grid.innerHTML = Array.from({ length: 6 }, () => '<div class="skeleton"></div>').join("");
  empty.classList.add("hidden");

  const params = new URLSearchParams();
  const q = document.getElementById("q").value.trim();
  const city = document.getElementById("city").value;
  const type = document.getElementById("type").value;
  const maxPrice = document.getElementById("maxPrice").value;
  if (q) params.set("q", q);
  if (city) params.set("city", city);
  if (type) params.set("type", type);
  if (maxPrice) params.set("maxPrice", maxPrice);
  params.set("status", "AVAILABLE");
  params.set("limit", "60");

  try {
    const data = await api("/api/search?" + params.toString(), { auth: false });
    const items = data.data || [];
    grid.innerHTML = items.map(listingCard).join("");
    meta.textContent = `${data.total} объявлений · ${data.tookMs} мс · источник: CQRS read model`;
    document.getElementById("resultsTitle").textContent =
      q || city || type || maxPrice ? "Результаты поиска" : "Доступные объявления";
    empty.classList.toggle("hidden", items.length > 0);
  } catch (e) {
    grid.innerHTML = "";
    meta.textContent = "Не удалось загрузить объявления";
    empty.classList.remove("hidden");
    showToast("Ошибка поиска: " + e.message, "err");
  }
}

function runSearch(event) {
  event.preventDefault();
  loadListings();
}

function resetSearch() {
  document.getElementById("q").value = "";
  document.getElementById("city").value = "";
  document.getElementById("type").value = "";
  document.getElementById("maxPrice").value = "";
  loadListings();
}

/* ---------------- Карточка объявления ---------------- */
async function openListing(id) {
  try {
    const data = await api(`/api/listings/${id}`, { auth: false });
    const listing = data.data;
    const [statusLabel, statusClass] = LISTING_STATUS[listing.status] || [listing.status, ""];
    const canApply = listing.status === "AVAILABLE";
    const isTenant = state.user && (state.user.role === "tenant" || state.user.role === "admin");

    document.getElementById("listingModalBody").innerHTML = `
      <span class="badge ${statusClass}">${escapeHtml(statusLabel)}</span>
      <h2 style="margin-top:10px">${escapeHtml(listing.title)}</h2>
      <p class="muted">${escapeHtml(listing.city)}${listing.district ? ", " + escapeHtml(listing.district) : ""} · ${escapeHtml(listing.address || "")}</p>
      <div class="modal-hero" ${listingCover(listing)}>
        <span class="price-tag">${money(listing.pricePerMonth)} / мес</span>
      </div>
      <div class="modal-facts">
        <div class="fact"><span>Тип</span><b>${escapeHtml(TYPE_LABELS[listing.type] || listing.type)}</b></div>
        <div class="fact"><span>Комнат</span><b>${escapeHtml(listing.rooms)}</b></div>
        <div class="fact"><span>Площадь</span><b>${escapeHtml(listing.area)} м²</b></div>
        <div class="fact"><span>Этаж</span><b>${escapeHtml(listing.floor)}</b></div>
        <div class="fact"><span>Депозит</span><b>${money(listing.deposit)}</b></div>
        <div class="fact"><span>ID</span><b>#${escapeHtml(listing.id)}</b></div>
      </div>
      <p>${escapeHtml(listing.description || "Описание не указано.")}</p>
      ${canApply ? `
      <form class="application-form" onsubmit="submitApplication(event, ${Number(listing.id)})">
        <div>
          <h3 style="font-size:16px;margin-bottom:4px">Подать заявку на аренду</h3>
          <p class="muted">Saga: резервирование → проверка документов → депозит → подтверждение</p>
        </div>
        <div class="check-row">
          <label><input type="checkbox" name="passport" checked> Паспорт</label>
          <label><input type="checkbox" name="income" checked> Справка о доходах</label>
          <label><input type="checkbox" name="invalid"> Недействительный документ</label>
        </div>
        <div class="sim-box">
          <div class="sim-title">Негативные сценарии для демонстрации</div>
          <div class="check-row">
            <label><input type="checkbox" name="simulateRegistryFailure"> Внешний реестр недоступен (Circuit Breaker)</label>
            <label><input type="checkbox" name="forceFailure"> Отказ оплаты депозита (компенсация Saga)</label>
          </div>
        </div>
        <button class="btn btn-primary" type="submit" ${isTenant ? "" : "disabled"}>
          ${isTenant ? "Отправить заявку" : "Доступно роли «Арендатор»"}
        </button>
        ${isTenant ? "" : '<p class="muted">Войдите под аккаунтом арендатора, чтобы подать заявку.</p>'}
      </form>` : `
      <div class="sim-box" style="margin-top:18px">
        <div class="sim-title">Объявление недоступно</div>
        <p style="font-size:13px;color:#7a5a13">Статус «${escapeHtml(statusLabel)}» — заявку подать нельзя. Дождитесь подтверждения или отмены текущей аренды.</p>
      </div>`}
    `;
    openModal("listingModal");
  } catch (e) {
    showToast("Не удалось открыть объявление: " + e.message, "err");
  }
}

/* ---------------- Заявка (Saga) ---------------- */
async function submitApplication(event, listingId) {
  event.preventDefault();
  if (!state.token) {
    showToast("Войдите, чтобы подать заявку");
    openAuth();
    return;
  }
  const form = event.target;
  const documentIds = [];
  if (form.passport.checked) documentIds.push("passport");
  if (form.income.checked) documentIds.push("income");
  if (form.invalid.checked) documentIds.push("invalid");

  const button = form.querySelector("button[type=submit]");
  button.disabled = true;
  button.textContent = "Отправляем…";

  try {
    const data = await api("/api/applications", {
      method: "POST",
      body: {
        listingId,
        documentIds,
        simulateRegistryFailure: form.simulateRegistryFailure.checked,
        forceFailure: form.forceFailure.checked,
      },
    });
    closeModal("listingModal");
    showToast("Заявка создана — Saga выполняется", "ok");
    await loadListings();
    showApplication(data.data.id);
  } catch (e) {
    showToast("Ошибка заявки: " + e.message, "err");
    button.disabled = false;
    button.textContent = "Отправить заявку";
  }
}

function statusBadge(status) {
  const [label, kind] = STATUS_LABELS[status] || [status, ""];
  return `<span class="badge status-${kind}">${escapeHtml(label)}</span>`;
}

function timelineClass(step) {
  if (["CONFIRMED", "DOCUMENTS_VERIFIED"].includes(step)) return "ok";
  if (["DOCUMENTS_REJECTED", "COMPENSATED"].includes(step)) return "err";
  if (["DOCUMENTS_PENDING", "DEPOSIT_REQUESTED"].includes(step)) return "wait";
  return "";
}

function renderTimeline(history) {
  const items = (history || []).slice().reverse();
  if (!items.length) return '<p class="muted">История пока пуста.</p>';
  return `<div class="timeline">${items.map((h) => `
    <div class="timeline-item ${timelineClass(h.step)}">
      <span class="timeline-dot"></span>
      <div class="timeline-step">${escapeHtml(STEP_LABELS[h.step] || h.step)}</div>
      ${h.details ? `<div class="timeline-details">${escapeHtml(h.details)}</div>` : ""}
      <div class="timeline-time">${escapeHtml(shortDate(h.at))} · ${escapeHtml(h.status || "")}</div>
    </div>`).join("")}</div>`;
}

function renderApplicationModal(app) {
  const terminal = ["CONFIRMED", "CANCELLED", "REJECTED"].includes(app.status);
  document.getElementById("applicationModalBody").innerHTML = `
    <div class="saga-head">
      <h2>Заявка #${escapeHtml(app.id)}</h2>
      ${statusBadge(app.status)}
    </div>
    <p class="muted">${escapeHtml(app.listingTitle || "")} · ${escapeHtml(app.city || "")}</p>
    <div class="modal-facts">
      <div class="fact"><span>Аренда</span><b>${money(app.monthlyRent)}</b></div>
      <div class="fact"><span>Депозит</span><b>${money(app.depositAmount)}</b></div>
      <div class="fact"><span>Шаг Saga</span><b>${escapeHtml(app.sagaStep || "—")}</b></div>
      <div class="fact"><span>Документы</span><b>${escapeHtml(app.documentDecision || "—")}</b></div>
    </div>
    ${app.cancelReason ? `<div class="sim-box"><div class="sim-title">Причина компенсации</div><p style="font-size:13px">${escapeHtml(app.cancelReason)}</p></div>` : ""}
    ${app.depositTransactionId ? `<p class="muted">Транзакция депозита: <b>${escapeHtml(app.depositTransactionId)}</b></p>` : ""}
    <h3 style="margin-top:18px;font-size:16px">История Saga</h3>
    <div id="timelineBox">${renderTimeline(app.history)}</div>
    <div class="saga-actions">
      ${app.status === "DOCUMENTS_PENDING"
        ? `<button class="btn btn-primary" onclick="retryDocuments(${app.id})">Повторить проверку документов</button>` : ""}
      ${!terminal && app.status !== "DOCUMENTS_PENDING"
        ? `<button class="btn btn-danger" onclick="cancelApplication(${app.id})">Отменить заявку</button>` : ""}
      <button class="btn btn-ghost" onclick="showApplications();closeModal('applicationModal')">К списку заявок</button>
    </div>
    ${terminal ? "" : '<p class="muted" style="margin-top:12px">Статус обновляется автоматически…</p>'}
  `;
  openModal("applicationModal");
}

function showApplication(id) {
  stopPolling();
  const tick = async () => {
    try {
      const data = await api(`/api/applications/${id}`);
      renderApplicationModal(data.data);
      const terminal = ["CONFIRMED", "CANCELLED", "REJECTED"].includes(data.data.status);
      if (terminal) {
        stopPolling();
        loadStats();
        loadListings();
      }
    } catch (e) {
      stopPolling();
      showToast("Ошибка загрузки заявки: " + e.message, "err");
    }
  };
  tick();
  state.pollTimer = setInterval(tick, 1500);
  setTimeout(stopPolling, 45000);
}

function stopPolling() {
  if (state.pollTimer) {
    clearInterval(state.pollTimer);
    state.pollTimer = null;
  }
}

async function retryDocuments(id) {
  try {
    const data = await api(`/api/applications/${id}/retry-documents`, { method: "POST" });
    renderApplicationModal(data.data);
    showToast("Проверка документов перезапущена", "ok");
    showApplication(id);
  } catch (e) {
    showToast("Не удалось повторить проверку: " + e.message, "err");
  }
}

async function cancelApplication(id) {
  if (!confirm("Отменить заявку и вернуть объявление в каталог?")) return;
  try {
    const data = await api(`/api/applications/${id}/cancel?reason=tenant_cancelled`, { method: "POST" });
    renderApplicationModal(data.data);
    stopPolling();
    await loadListings();
    showToast("Заявка отменена, объявление снова доступно", "ok");
  } catch (e) {
    showToast("Не удалось отменить заявку: " + e.message, "err");
  }
}

/* ---------------- Мои заявки ---------------- */
async function loadApplications() {
  const box = document.getElementById("applicationsList");
  box.innerHTML = '<div class="skeleton" style="height:110px"></div>';
  try {
    const data = await api("/api/applications");
    const items = data.data || [];
    if (!items.length) {
      box.innerHTML = `<div class="empty">
        <div class="empty-icon">◇</div>
        <h3>Заявок пока нет</h3>
        <p>Найдите объявление и отправьте первую заявку на аренду.</p>
      </div>`;
      return;
    }
    box.innerHTML = items.map((app) => `
      <article class="application-card" onclick="showApplication(${app.id})" style="cursor:pointer">
        <div>
          <h3>${escapeHtml(app.listingTitle || "Объявление #" + app.listingId)}</h3>
          <div class="app-meta">
            <span>${escapeHtml(app.city || "")}</span>
            <span>Аренда: ${money(app.monthlyRent)}</span>
            <span>Депозит: ${money(app.depositAmount)}</span>
            <span>Создана: ${escapeHtml(shortDate(app.createdAt))}</span>
          </div>
        </div>
        <div class="app-side">
          ${statusBadge(app.status)}
          <span class="muted">${escapeHtml(app.sagaStep || "")}</span>
        </div>
      </article>`).join("");
  } catch (e) {
    box.innerHTML = `<div class="empty"><h3>Не удалось загрузить заявки</h3><p>${escapeHtml(e.message)}</p></div>`;
  }
}

async function loadApplicationsIfVisible() {
  if (currentView === "applications") await loadApplications();
}

/* ---------------- Создание объявления ---------------- */
async function createListing(event) {
  event.preventDefault();
  if (!state.token) {
    showToast("Войдите как арендодатель");
    openAuth();
    return;
  }
  const form = event.target;
  const field = (name) => form.elements[name];
  const payload = {
    title: field("title").value.trim(),
    description: field("description").value.trim(),
    city: field("city").value,
    district: field("district").value.trim(),
    address: field("address").value.trim(),
    type: field("type").value,
    rooms: Number(field("rooms").value),
    area: Number(field("area").value),
    floor: Number(field("floor").value),
    pricePerMonth: Number(field("pricePerMonth").value),
    deposit: Number(field("deposit").value),
  };
  try {
    await api("/api/listings", { method: "POST", body: payload });
    showToast("Объявление опубликовано. Через пару секунд оно появится в поиске (CQRS)", "ok");
    form.reset();
    showSearch();
  } catch (e) {
    showToast("Не удалось опубликовать: " + e.message, "err");
  }
}

/* ---------------- Инициализация ---------------- */
document.addEventListener("DOMContentLoaded", () => {
  if (state.token) {
    const payload = decodeJwt(state.token);
    if (payload && payload.exp && payload.exp * 1000 < Date.now()) clearSession();
    else state.user = payload;
  }
  renderAccount();
  showSearch();

  document.querySelectorAll(".modal").forEach((modal) => {
    modal.addEventListener("click", (e) => {
      if (e.target === modal) closeModal(modal.id);
    });
  });
  document.addEventListener("keydown", (e) => {
    if (e.key === "Escape") {
      document.querySelectorAll(".modal:not(.hidden)").forEach((m) => closeModal(m.id));
    }
  });
});
