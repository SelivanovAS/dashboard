import { readGatewayImportBody } from "./import_gateway.js";
import { renderAdminHtml } from "./admin_page.js";
import { readProfile, recordProfileUse, profileLifecycleFields, cleanupProfiles, PROFILE_CLEANUP_CRON } from "./profile_lifecycle.js";

// Нерабочие праздничные дни РФ на 2026 год (производственный календарь).
// Постановление Правительства РФ от 24.09.2025 N 1466.
// Обновлять ежегодно после публикации нового постановления.
const HOLIDAYS_2026 = new Set([
  "01-01", "01-02", "01-03", "01-04", "01-05", "01-06", "01-07", "01-08",
  "01-09", // перенос с 03.01 (сб)
  "02-23",
  "03-08", "03-09", // 08.03 (вс) + перенос на 09.03 (пн)
  "05-01",
  "05-09", "05-11", // 09.05 (сб) + перенос на 11.05 (пн)
  "06-12",
  "11-04",
  "12-31", // перенос с 04.01 (вс)
]);

// ── Пер-инстансные настройки (форк территории меняет ТОЛЬКО wrangler.toml) ──
// Значения берутся из [vars] wrangler.toml (env), фолбэки — боевые значения
// ХМАО-инстанса: воркер работает и до деплоя с vars. env недоступен на уровне
// модуля (только в хендлерах), поэтому fetch/scheduled кладут его в RUNTIME_ENV.
let RUNTIME_ENV = {};
function cfgVar(name, fallback) {
  const v = RUNTIME_ENV && RUNTIME_ENV[name];
  return (v === undefined || v === null || v === "") ? fallback : v;
}

// GitHub Pages URL для CORS
const ALLOWED_ORIGIN_DEFAULT = "https://selivanovas.github.io";
function allowedOrigin() { return cfgVar("ALLOWED_ORIGIN", ALLOWED_ORIGIN_DEFAULT); }

function isHoliday(date) {
  // Второй щит: суббота/воскресенье — нерабочие дни. Защищает от сюрпризов
  // cron-парсера (см. wrangler.toml) и от ручной правки расписания.
  // getDay(): 0 = Sunday, 6 = Saturday — стандарт JS.
  const dow = date.getDay();
  if (dow === 0 || dow === 6) return true;
  const mm = String(date.getMonth() + 1).padStart(2, "0");
  const dd = String(date.getDate()).padStart(2, "0");
  const key = `${mm}-${dd}`;
  const year = date.getFullYear();
  const holidays = { 2026: HOLIDAYS_2026 };
  const set = holidays[year];
  return set ? set.has(key) : false;
}

function corsHeaders(origin) {
  const allowed = Array.isArray(RUNTIME_ENV.ALLOWED_ORIGINS)
    ? RUNTIME_ENV.ALLOWED_ORIGINS.includes(origin)
    : origin === allowedOrigin() || origin === "http://localhost:8081";
  return {
    "Access-Control-Allow-Origin": allowed ? origin : "",
    "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
    "Access-Control-Allow-Headers": "Content-Type, Authorization, Idempotency-Key",
    "Vary": "Origin",
  };
}

// ── HTTP-обработчик (push-подписки) ──────────────────────────────────────────

// Ключ KV из endpoint подписки. Хвост endpoint браузерного push-сервиса
// уникален и стабилен в рамках одной подписки.
function endpointToKey(endpoint) {
  const parts = endpoint.split("/");
  return `sub:${parts[parts.length - 1].slice(0, 80)}`;
}

// ── Профили синхронизации звёзд (multi-device watchlist) ─────────────────────
// Профиль = общий watchlist нескольких устройств одного юриста. Живёт в этом
// же KV под ключом profile:<uuid>; устройство хранит profile_id в localStorage
// (lsKey фронта) и шлёт его в /subscribe — ротация push-endpoint связку не
// рвёт. Auth-модель — как у /watchlist: знание случайного id = доступ, поэтому
// profile_id — bearer-секрет (только POST-body, в логах — первые 8 символов).
// Схема profile:<uuid>: { schema_version: 1, watchlist: [...],
//   updated_at: <мс эпохи, number — LWW-таймстамп НАБОРА, ставит только
//   Worker при принятой записи>, created_at: ISO }.
// ⚠️ Расширение под заметки (этап 2) — со СВОИМ notes_updated_at:
//   updated_at принадлежит watchlist'у, а не записи целиком.
// Профиль пишется БЕЗ expirationTtl. С 15.09.2026 отдельный модуль
// profile_lifecycle.js учитывает использование (не чаще раза в сутки),
// удаляет неактивные профили через 7/30 дней и даёт 7 дней восстановления.
// Активность не переписывает watchlist; административное чтение её не продлевает.

const KV_SUB_TTL_SEC = 60 * 24 * 3600; // TTL записей sub:* (60 дней)
// Код — ТОЛЬКО цифры, 6 знаков (решение юриста 26.08.2026): вводится с
// цифровой клавиатуры телефона, показ «123-456», дефис при вводе не нужен
// (поле чистит нецифры само). 10^6 комбинаций — немного, но код живёт
// 10 минут, одноразовый, существует только пока юрист жмёт кнопку, а лимит
// Workers free (100k req/день на ВСЁ) делает перебор окна нереальным.
const PAIR_CODE_ALPHABET = "0123456789";
const PAIR_CODE_LEN = 6;
const PAIR_CODE_TTL_SEC = 600; // код связывания живёт 10 минут, одноразовый

function profileKey(id) { return `profile:${id}`; }
function paircodeKey(code) { return `paircode:${code}`; }
function shortProfileId(id) { return String(id || "").slice(0, 8); }
function looksLikeProfileId(id) {
  return typeof id === "string" && /^[0-9a-f-]{36}$/.test(id);
}
// Ввод кода руками: терпим регистр, пробелы и дефис показа «ABC-234».
function normalizePairCode(s) {
  return String(s || "").toUpperCase().replace(/[\s-]/g, "").slice(0, 16);
}
function genPairCode() {
  // rejection sampling: байты за порогом (наибольшее кратное длине алфавита,
  // 250 для 10 цифр) отбрасываем — иначе остаток от деления даёт перекос к
  // началу алфавита.
  const limit = 256 - (256 % PAIR_CODE_ALPHABET.length);
  const out = [];
  while (out.length < PAIR_CODE_LEN) {
    const buf = new Uint8Array(PAIR_CODE_LEN * 2);
    crypto.getRandomValues(buf);
    for (const b of buf) {
      if (b < limit && out.length < PAIR_CODE_LEN) {
        out.push(PAIR_CODE_ALPHABET[b % PAIR_CODE_ALPHABET.length]);
      }
    }
  }
  return out.join("");
}
// Общая санитизация клиентского массива номеров (исторические правила
// /watchlist): только строки, длина <100, максимум 500, дедуп.
function sanitizeWatchlistInput(arr) {
  return Array.from(new Set(
    (Array.isArray(arr) ? arr : [])
      .filter((x) => typeof x === "string" && x.length > 0 && x.length < 100)
      .slice(0, 500)
  ));
}
function unionWatchlists(a, b) {
  return Array.from(new Set([...(a || []), ...(b || [])]));
}
async function getProfile(env, id, options = {}) {
  return readProfile(env, id, options);
}
async function putProfile(env, id, profile) {
  // ⚠️ Без expirationTtl — см. шапку блока профилей.
  await env.PUSH_SUBSCRIPTIONS.put(profileKey(id), JSON.stringify(profile));
}
async function writeProfileWatchlist(env, id, profile, canonicalArr) {
  profile.watchlist = canonicalArr;
  profile.updated_at = Math.max(Date.now(), (Number(profile.updated_at) || 0) + 1);
  await putProfile(env, id, profile);
  return profile;
}
// Привязка push-подписки устройства к профилю (best-effort: у устройства без
// push подписки нет вовсе — его связку хранит только localStorage фронта).
async function attachSubToProfile(env, endpoint, profileId) {
  if (!endpoint || typeof endpoint !== "string") return;
  const key = endpointToKey(endpoint);
  const existing = await env.PUSH_SUBSCRIPTIONS.get(key);
  if (!existing) return;
  try {
    const sub = JSON.parse(existing);
    if (sub.profile_id === profileId) return; // уже привязана — экономим write
    sub.profile_id = profileId;
    await env.PUSH_SUBSCRIPTIONS.put(key, JSON.stringify(sub), {
      expirationTtl: KV_SUB_TTL_SEC,
    });
  } catch (_) { /* битый JSON перезапишет следующий /subscribe */ }
}
// Подставляет профильный watchlist в записи подписок (выдачи /subscriptions
// и /admin/data): Python и админка видят актуальный ОБЩИЙ набор, а delivery.py
// о профилях не знает вовсе (0 строк правок — осознанный контракт, страж
// TestDeliveryFrozen). Профили читаются с дедупом по id.
async function resolveProfilesInto(env, subs) {
  const ids = Array.from(new Set(
    subs
      .filter((s) => s && looksLikeProfileId(s.profile_id))
      .map((s) => s.profile_id)
  ));
  const profiles = new Map();
  if (!ids.length) return profiles;
  await Promise.all(ids.map(async (id) => {
    const p = await getProfile(env, id);
    if (p) profiles.set(id, p);
  }));
  for (const s of subs) {
    if (!s || !s.profile_id) continue;
    const p = profiles.get(s.profile_id);
    if (!p) continue; // профиль удалён — остаётся замороженный снимок sub
    s.watchlist = Array.isArray(p.watchlist) ? p.watchlist : [];
    if (typeof p.updated_at === "number") {
      s.last_watchlist_update_at = new Date(p.updated_at).toISOString();
      // LWW-штамп набора для канонизации (Python шлёт его назад как wl_ts в
      // /admin/watchlist): между GET /subscriptions и POST проходит вся
      // рассылка, и без штампа устаревший снимок затирал бы звезду,
      // поставленную юристом в этом окне. Имя нейтральное — delivery.py
      // о профилях знать не должен (страж TestDeliveryFrozen).
      s.wl_ts = p.updated_at;
    }
  }
  return profiles;
}

// ── Счётчик посещений дашборда (31.08.2026) ──────────────────────────────────
// Вопрос юриста «пользуются ли инструментом коллеги» ответа не имел вовсе:
// дашборд — публичная страница GitHub Pages (логов доступа GitHub не даёт), а
// Worker при обычном визите не получал НИ ОДНОГО запроса (/subscribe летит
// только у уже существующей push-подписки, /profile/get — только при связке
// устройств, данные страница грузит с Pages мимо Worker'а). Единственным
// следом был sub.last_seen_at — только у подписчиков, с 12-часовой
// гранулярностью и без истории (хранит одно последнее значение).
//
// Счёт АНОНИМНЫЙ (решение юриста 31.08.2026): устройства различаются между
// собой, но с подписками, профилями и именами НЕ связываются. В KV не
// попадают ни IP (CF-Connecting-IP), ни request.cf, ни сырой User-Agent —
// под корпоративным NAT Сбера адрес у всех общий и людей не различает, а
// хранить адреса устройств сотрудников банка в стороннем KV — цена без выгоды.
//
// Схема: visit:d:<ГГГГ-ММ-ДД>:<vid> = "1", TTL 60 дней; вся статистика лежит в
// metadata — list() отдаёт её вместе с ключами, поэтому админский эндпоинт
// читает историю ОДНИМ list без единого get.
//
// ⚠️ Бюджет free-tier — 1000 KV writes в день на АККАУНТ, а территорий две
// (инцидент 17.07.2026). Поэтому запись ровно одна на (устройство × день):
// перед put стоит get того же ключа, и повторный заход в тот же день не пишет
// ВООБЩЕ. Цена — счётчика «сколько раз за день открыл» нет: он стоил бы сотни
// writes ради метрики, которой юрист не просил (спрашивал он «сколько
// человек»). Гонок нет by design: ключ принадлежит одному устройству,
// read-modify-write общего ключа тут не используется.
const VISIT_TTL_SEC = 60 * 86400; // ретенция 60 дней
// ⚠️ Секунды в сутках записаны одним числом намеренно: страж
// test_sub_ttl_named_constant требует, чтобы разложенная на множители форма
// встречалась в файле РОВНО один раз — у KV_SUB_TTL_SEC подписок (он ловит
// инлайновый «магический» TTL в новых put).
// День считаем по территориальному времени, а не по UTC: ХМАО, ЕКБ и ЯНАО —
// все UTC+5, и заход в 02:00 по местному иначе попал бы во вчерашний день
// (тот же приём, что у крона ниже, где сдвиг на МСК).
const VISIT_TZ_OFFSET_H = 5;
function visitLocalIso(ms) {
  return new Date(ms + VISIT_TZ_OFFSET_H * 3600 * 1000).toISOString();
}
function visitDayKey(ms) { return visitLocalIso(ms).slice(0, 10); }
function visitTimeHHMM(ms) { return visitLocalIso(ms).slice(11, 16); }
function looksLikeVisitId(v) {
  return typeof v === "string" && /^[0-9a-f-]{8,64}$/i.test(v);
}
// Грубый класс устройства. Намеренно КОРОЧЕ detectDevice() админки (там ещё и
// браузер) — это не второй экземпляр тех же правил и синхронизировать их не
// нужно: юристу важно «телефон или рабочий компьютер», а не версия Chrome.
function visitorDeviceClass(ua) {
  const s = String(ua || "");
  if (/iPad/.test(s)) return "iPad";
  if (/iPhone|iPod/.test(s)) return "iPhone";
  if (/Android/.test(s)) return "Android";
  if (/Macintosh/.test(s)) return "macOS";
  if (/Windows/.test(s)) return "Windows";
  if (/Linux/.test(s)) return "Linux";
  return "другое";
}

async function handleVisit(request, env) {
  const origin = request.headers.get("Origin") || "";
  // Пинг НИКОГДА не отвечает ошибкой: он фоновый, клиент ответ не читает, а
  // 4xx/5xx в консоли юриста выглядели бы поломкой дашборда.
  const ok = () => new Response(null, { status: 204, headers: corsHeaders(origin) });
  try {
    // text/plain — CORS-safelisted Content-Type: браузер не шлёт preflight
    // OPTIONS, и пинг стоит один запрос вместо двух.
    // ⚠️ Два предохранителя публичного эндпоинта. /visit — единственный путь,
    // который пишет в KV БЕЗ аутентификации, а бюджет writes общий на аккаунт:
    // шторм сюда положил бы заодно /subscribe и журнал прогонов.
    // (1) Выключатель на случай, если это всё-таки случится: правится в [vars]
    //     wrangler.toml + wrangler deploy, фронт трогать не нужно.
    if (cfgVar("VISITS_ENABLED", "1") !== "1") return ok();
    // (2) Гард по Origin. Дашборд и Worker на разных доменах, поэтому браузер
    //     шлёт Origin всегда — легального визита это не отсекает, а случайный
    //     сканер до put не доходит. Защитой это НЕ является (вне браузера
    //     заголовок подделывается свободно) — только фильтр шума.
    if (!corsHeaders(origin)["Access-Control-Allow-Origin"]) return ok();
    const body = JSON.parse(await request.text());
    if (!body || !looksLikeVisitId(body.v)) return ok();
    const now = Date.now();
    const key = `visit:d:${visitDayKey(now)}:${body.v}`;
    // ⚠️ Гейт бюджета: запись этого дня уже есть — выходим БЕЗ put. Читать
    // дёшево (100k reads/день), писать дорого (1000 writes/день на аккаунт).
    if ((await env.PUSH_SUBSCRIPTIONS.get(key)) !== null) return ok();
    await env.PUSH_SUBSCRIPTIONS.put(key, "1", {
      expirationTtl: VISIT_TTL_SEC,
      metadata: {
        t: visitTimeHHMM(now),
        os: visitorDeviceClass(request.headers.get("User-Agent")),
        // Единственное неанонимное поле — и оно про самого владельца: без него
        // «3 человека сегодня» может оказаться им же с трёх устройств.
        own: body.own === 1 ? 1 : 0,
      },
    });
    return ok();
  } catch (_) {
    return ok();
  }
}

// ── Канонизация watchlist (Этап 4c) ──────────────────────────────────────────
// При POST /watchlist и /admin/watchlist прогоняем входящие номера через
// alias-карту от текущего cases.json. ★ на апел./касс./hybrid → канон. FI-ID.
// Идея зеркальная Этапу 4a (Python) и Этапу 1 (inline-JS админки).

const CASES_DATA_URL_DEFAULT = "https://selivanovas.github.io/dashboard/data/cases.json";
function casesDataUrl() { return cfgVar("CASES_DATA_URL", CASES_DATA_URL_DEFAULT); }
// Производные URL территории — ВСЕ данные страницы админки выводятся из
// CASES_DATA_URL (wrangler.toml форка), а не хардкодятся: иначе админка
// Урала показывала бы дела и здоровье парсеров ХМАО.
function siteBaseUrl() {
  // "https://…/dashboard/data/cases.json" → "https://…/dashboard"
  return casesDataUrl().replace(/\/data\/cases\.json$/, "");
}
function adminPageConfig() {
  const base = siteBaseUrl();
  return {
    casesUrl: base + "/data/cases.json",
    archiveUrl: base + "/data/cases_archive.json",
    bankUrl: base + "/data/cases_bank.json",
    bankArchiveUrl: base + "/data/cases_bank_archive.json",
    digestUrl: base + "/data/last_digest.json",
    healthUrl: base + "/data/parse_health.json",
    bankParseUrl: base + "/data/bank_parse_report.json",
    dashboardUrl: base + "/sberbank_dashboard.html",
    siteBase: base,
    ghRepo: cfgVar("GH_REPO", GH_REPO_DEFAULT),
  };
}

function wnBareCaseNumber(n) {
  return String(n || "").trim().split(/[\s(]/)[0];
}
function wnExtractParenNumbers(s) {
  const m = String(s || "").match(/\(([^)]+)\)/);
  if (!m) return [];
  return m[1].split(/[;,]/).map((x) => wnBareCaseNumber(x)).filter(Boolean);
}
function wnBuildAliasToCanonical(cases) {
  const map = new Map();
  for (const c of cases || []) {
    const canonical = wnBareCaseNumber(c.id);
    if (!canonical) continue;
    const fi = c.first_instance || {};
    const ap = c.appeal || {};
    const ca = c.cassation || {};
    const candidates = [
      c.id,
      fi.case_number, fi.material_number,  // material_number — М-предок (Этап 3)
      ap.case_number,
      ca.case_number, ca.cassation_number,
      ...wnExtractParenNumbers(c.id),
    ];
    // Композитный алиас «домен|номер» — форма звёзд трека «Иски банка»
    // (номера не уникальны между судами). Пока дело живёт в cases_bank.json,
    // composite-запись проходит канонизацию без изменений (карта её не
    // знает); когда дело переезжает в основной cases.json (апелляция) —
    // запись отсюда резолвит composite в bare-канон, звезда «оживает».
    const dom = String(fi.court_domain || "").trim();
    for (const raw of candidates) {
      const bare = wnBareCaseNumber(raw);
      if (!bare) continue;
      if (!map.has(bare)) map.set(bare, canonical);
      if (dom && !map.has(dom + "|" + bare)) map.set(dom + "|" + bare, canonical);
    }
  }
  return map;
}
// Общий загрузчик JSON-данных территории через CF edge cache. TTL 300s —
// данные регенерируются прогоном раз в день, держать дольше нет смысла,
// держать короче — лишние fetch'и. Ошибка сети или не-2xx → null (никаких
// исключений наружу: каждый потребитель решает сам, чем жить без данных).
async function fetchJsonCached(url) {
  try {
    if (RUNTIME_ENV.API_DATA) return await RUNTIME_ENV.API_DATA.read(url);
    const r = await fetch(url, {
      cf: { cacheTtl: 300, cacheEverything: true },
    });
    if (!r.ok) return null;
    return await r.json();
  } catch (e) {
    console.warn(`Данные недоступны (${url}):`, e);
    return null;
  }
}

// Возвращает Map<bare → canonical> от свежего cases.json (fetchJsonCached).
// Если cases.json недоступен, возвращает null — в этом случае канонизация
// пропускается и в KV ложится то, что отправил клиент.
async function getAliasMapCached() {
  if (RUNTIME_ENV.API_DATA) return await RUNTIME_ENV.API_DATA.aliases();
  const j = await fetchJsonCached(casesDataUrl());
  if (!j) return null;
  const list = Array.isArray(j?.cases) ? j.cases : [];
  return wnBuildAliasToCanonical(list);
}
// Канонизирует массив номеров через alias-карту. Дедупит, сохраняет порядок.
// Если aliasMap = null — возвращает исходный массив без изменений.
function canonicalizeWatchlistArr(arr, aliasMap) {
  if (!aliasMap) return arr;
  const out = [];
  const seen = new Set();
  for (const x of arr || []) {
    const bare = wnBareCaseNumber(x);
    if (!bare) continue;
    const canonical = aliasMap.get(bare) || bare;
    if (!seen.has(canonical)) {
      seen.add(canonical);
      out.push(canonical);
    }
  }
  return out;
}

// ── Календарный фид (iCalendar/webcal) ──────────────────────────────────────
// Персональная подписка «Мои заседания»: GET /calendar/<token>.ics отдаёт
// заседания дел из watchlist профиля, календарь клиента (iPhone/Google/
// Outlook) поллит ссылку сам. profile_id — bearer-секрет и в URL ему не
// место (см. шапку блока профилей), поэтому у фида СВОЙ производный
// read-only токен: calfeed:<uuid> → {profile_id}. Компрометация ссылки =
// только чтение расписания; лечится перевыпуском (POST /profile/
// calendar-token с regenerate — старый индекс удаляется).
// KV-бюджет: выпуск токена = 2 writes однократно на юриста; поллинг фида =
// 2 reads (индекс + профиль), lists — 0. Free-tier не задевается.

function feedTokenKey(t) { return `calfeed:${t}`; }
// TZ территории. Обе территории (ХМАО, Урал) — Asia/Yekaterinburg (+05:00);
// форк с другим поясом задаёт CAL_TZID в [vars] wrangler.toml (вместе с
// CAL_TZ_OFFSET_MIN — смещением в минутах для расчёта «сегодня» региона).
function calTzid() { return cfgVar("CAL_TZID", "Asia/Yekaterinburg"); }
function calTzOffsetMin() { return Number(cfgVar("CAL_TZ_OFFSET_MIN", 300)); }
function calFeedName() { return cfgVar("CAL_FEED_NAME", "Мои заседания"); }

// Экранирование текстовых значений по RFC 5545: \ ; , и перевод строки.
function icsEscape(s) {
  return String(s || "")
    .replace(/\\/g, "\\\\")
    .replace(/;/g, "\\;")
    .replace(/,/g, "\\,")
    .replace(/\r?\n/g, "\\n");
}
// Свёртка длинной строки по 75 ОКТЕТОВ (не символов!): кириллица в UTF-8 —
// 2 байта на букву, и резать посреди code point нельзя — клиенты выбрасывают
// битые события. Продолжение — CRLF + пробел (RFC 5545 §3.1).
function icsFold(line) {
  const enc = new TextEncoder();
  if (enc.encode(line).length <= 75) return line;
  const out = [];
  let cur = "";
  let curLen = 0;
  let limit = 75;
  for (const ch of line) { // итерация по code point'ам, не по code unit'ам
    const chLen = enc.encode(ch).length;
    if (curLen + chLen > limit) {
      out.push(cur);
      cur = " ";
      curLen = 1;
      limit = 75;
    }
    cur += ch;
    curLen += chLen;
  }
  if (cur) out.push(cur);
  return out.join("\r\n");
}
// "29.08.2026" → "20260829" (формат DATE iCalendar) | null при мусоре.
function calDateLocal(ddmmyyyy) {
  const m = String(ddmmyyyy || "").match(/^(\d{2})\.(\d{2})\.(\d{4})$/);
  return m ? `${m[3]}${m[2]}${m[1]}` : null;
}
// "17:20" → "1720" | null (время в карточке бывает пустым — тогда all-day).
function calTimeLocal(hhmm) {
  const m = String(hhmm || "").match(/^(\d{1,2}):(\d{2})$/);
  // 00:00 — заглушка ГАС «время не указано», как в шаблоне дайджеста.
  if (!m || Number(m[1]) > 23 || Number(m[2]) > 59 || Number(m[1]) + Number(m[2]) === 0) return null;
  return `${m[1].padStart(2, "0")}${m[2]}`;
}
// «Сегодня» в выбранном поясе суда, формат YYYYMMDD — граница отбора событий.
function calTodayYmd(nowMs, timezone = calTzid()) {
  const parts = new Intl.DateTimeFormat("en-GB", { timeZone: timezone,
    year: "numeric", month: "2-digit", day: "2-digit" }).formatToParts(nowMs);
  const part = (name) => parts.find((p) => p.type === name).value;
  return part("year") + part("month") + part("day");
}
// Время карточки — местные часы СУДА. КСОЮ может находиться в другом поясе.
function calCourtMeta(block, region, stage) {
  const r = region || {};
  // Апелляция и старый президиум делят домен, но читают разные разделы.
  const courts = stage === "cassation"
    ? [...(r.presidium_courts || []), ...(r.cassation ? [r.cassation] : [])]
    : stage === "appeal" ? (r.appeal_courts || []) : (r.fi_courts || []);
  const domain = String(block.court_domain || "").toLowerCase();
  return courts.find((c) => c.domain === domain) ||
    (stage === "cassation" && !domain ? r.cassation : null) || {};
}
function calHearingTimezone(block, region, stage) {
  const meta = calCourtMeta(block, region, stage);
  for (const timezone of [block.timezone, meta.timezone, region && region.timezone, calTzid()]) {
    if (!timezone) continue;
    try { new Intl.DateTimeFormat("en", { timeZone: timezone }); return timezone; } catch (_) {}
  }
  return "Asia/Yekaterinburg";
}
function calLocalUtcMs(dateYmd, time, timezone) {
  const local = Date.UTC(Number(dateYmd.slice(0, 4)), Number(dateYmd.slice(4, 6)) - 1,
    Number(dateYmd.slice(6, 8)), Number((time || "0000").slice(0, 2)), Number((time || "0000").slice(2)));
  const formatter = new Intl.DateTimeFormat("en-GB", { timeZone: timezone,
    year: "numeric", month: "2-digit", day: "2-digit", hour: "2-digit", minute: "2-digit", second: "2-digit", hourCycle: "h23" });
  let utc = local;
  for (let i = 0; i < 3; i++) {
    const parts = formatter.formatToParts(utc);
    const part = (name) => Number(parts.find((p) => p.type === name).value);
    const shown = Date.UTC(part("year"), part("month") - 1, part("day"), part("hour"), part("minute"), part("second"));
    const delta = local - shown;
    utc += delta;
    if (!delta) break;
  }
  return utc;
}

// Выбор активного блока стадии — зеркало jsonToCase фронта (app.js): кассация
// при живом cs.case_number; апелляция в appeal/cassation_watch/cassation_
// pending при живом ap.case_number; иначе первая инстанция.
// → {stage, block, dateYmd, time, canon} | null (нет назначенной даты).
function calSelectHearing(c, region) {
  const fi = c.first_instance || {};
  const ap = c.appeal || {};
  const cs = c.cassation || {};
  const stageRaw = c.current_stage || "appeal";
  const isCass = stageRaw === "cassation" && !!cs.case_number;
  const isAppeal = (stageRaw === "appeal" || stageRaw === "cassation_watch" ||
    stageRaw === "cassation_pending") && !!ap.case_number;
  const block = isCass ? cs : (isAppeal ? ap : fi);
  const stage = isCass ? "cassation" : (isAppeal ? "appeal" : "first_instance");
  const dateYmd = calDateLocal(block.hearing_date);
  if (!dateYmd) return null; // фолбэк-выдирание даты из текста события
  // осознанно НЕ зеркалим: там дата размещения, а не проведения.
  return {
    stage,
    block,
    dateYmd,
    time: calTimeLocal(block.hearing_time),
    canon: wnBareCaseNumber(c.id),
    timezone: calHearingTimezone(block, region, stage),
    courtMeta: calCourtMeta(block, region, stage),
  };
}
// Зал/кабинет из events[] активного блока: событие с датой заседания несёт
// place («каб. №304», «Зал 5»). У трека банка events лениво в другом файле —
// вернётся '' и LOCATION останется без кабинета.
function calHearingPlace(sel) {
  const events = Array.isArray(sel.block.events) ? sel.block.events : [];
  const raw = String(sel.block.hearing_date || "");
  let place = "";
  for (const e of events) {
    if (e && e.date === raw && e.place) place = String(e.place);
  }
  // Кассация 7kas пишет в place целую фразу «Рассматриваются… единолично
  // без проведения судебного заседания» — это не кабинет, отсекаем длинное.
  return place.length > 60 ? "" : place;
}
// Фильтры отбора — осознанно ПРОЩЕ фронтового classifyStatus: прошедшая
// hearing_date сама вычищает решённые дела при следующем поллинге.
function calCaseIncluded(sel, todayYmd) {
  if (sel.dateYmd < todayYmd) return false; // только сегодня и будущее
  const evLow = String(sel.block.last_event || "").toLowerCase();
  if (evLow.includes("приостановлен")) return false; // экспертиза, розыск
  if (/оставлен[оа]?\s+без\s+движения/.test(evLow) || evLow.includes("без движения")) {
    return false; // «без движения до …» — не заседание
  }
  return true;
}
// Мини-порт buildCourtLink фронта (только pipe-формат "id|uuid"): ссылка на
// карточку суда для DESCRIPTION. FI: new=0; апел.: new=5; КСОЮ: new=2800001.
function calBuildCourtLink(sel) {
  const b = sel.block;
  const linkRaw = String(b.link || "");
  if (/^https?:\/\//.test(linkRaw)) return linkRaw;
  const pm = linkRaw.match(/^(\d+)\|([a-f0-9-]+)$/);
  if (!pm || !b.court_domain) return "";
  const meta = sel.courtMeta || {};
  const did = b.delo_id || meta.delo_id || (sel.stage === "cassation" ? 2800001 : sel.stage === "appeal" ? 5 : 1540005);
  const srv = b.srv_num || meta.srv_num || 1;
  const newParam = b.new != null ? b.new : meta.new != null ? meta.new : sel.stage === "cassation" ? 2800001 : (sel.stage === "appeal" ? 5 : 0);
  return `https://${b.court_domain}/modules.php?name=sud_delo&srv_num=${srv}&name_op=case&case_id=${pm[1]}&case_uid=${pm[2]}&delo_id=${did}&new=${newParam}`;
}
// UTC-штамп для DTSTAMP: исходное локальное время суда в его часовом поясе.
// СТАБИЛЬНЫЙ (производный от DTSTART, не Date.now()): тело фида не должно
// меняться от поллинга к поллингу без реальной причины.
function calDtstampUtc(dateYmd, time, timezone = calTzid()) {
  const d = new Date(calLocalUtcMs(dateYmd, time, timezone));
  return d.toISOString().replace(/[-:]/g, "").replace(/\.\d{3}Z$/, "Z");
}
// Одно событие VEVENT. UID = <canon>--<stage>@<host>: без даты (перенос
// заседания ОБНОВЛЯЕТ событие, а не плодит новое), со стадией (заседания
// первой инстанции и апелляции одного дела сосуществуют), canon стабилен
// при переезде дела между стадиями, @host разводит территории.
function buildVevent(sel, c, host, tzid) {
  const b = sel.block;
  const timezone = sel.timezone || tzid || calTzid();
  const lines = ["BEGIN:VEVENT"];
  const uid = `${sel.canon.replace(/\s+/g, "")}--${sel.stage}@${host}`;
  lines.push(`UID:${icsEscape(uid)}`);
  lines.push(`DTSTAMP:${calDtstampUtc(sel.dateYmd, sel.time, timezone)}`);
  if (sel.time) {
    const end = new Date(calLocalUtcMs(sel.dateYmd, sel.time, timezone) + 3600000);
    lines.push(`DTSTART:${calDtstampUtc(sel.dateYmd, sel.time, timezone)}`);
    lines.push(`DTEND:${end.toISOString().replace(/[-:]/g, "").replace(/\.\d{3}Z$/, "Z")}`);
  } else {
    // Время суду ещё неизвестно — событие на весь день (DTEND = след. день).
    const d = new Date(Date.UTC(
      Number(sel.dateYmd.slice(0, 4)), Number(sel.dateYmd.slice(4, 6)) - 1,
      Number(sel.dateYmd.slice(6, 8)) + 1
    ));
    const next = `${d.getUTCFullYear()}${String(d.getUTCMonth() + 1).padStart(2, "0")}${String(d.getUTCDate()).padStart(2, "0")}`;
    lines.push(`DTSTART;VALUE=DATE:${sel.dateYmd}`);
    lines.push(`DTEND;VALUE=DATE:${next}`);
  }
  // Заголовок: «Заседание <номер> — <оппонент>» (оппонент банка — истец,
  // когда банк ответчик, иначе ответчик); апел./касс. — со своим префиксом.
  const prefix = sel.stage === "cassation" ? "Кассация" :
    (sel.stage === "appeal" ? "Апелляция" : "Заседание");
  const opponent = (c.bank_role === "Ответчик" ? c.plaintiff : c.defendant) || "";
  const number = b.case_number || c.id || "";
  lines.push(`SUMMARY:${icsEscape(`${prefix} ${number}${opponent ? " — " + opponent : ""}`)}`);
  const place = calHearingPlace(sel);
  const court = b.court || "";
  if (court || place) {
    lines.push(`LOCATION:${icsEscape(place ? `${court}, ${place}` : court)}`);
  }
  const descParts = [];
  const zoneLabel = timezone === "Europe/Samara" ? "Самара, UTC+4" : timezone === "Asia/Yekaterinburg" ? "UTC+5" : timezone;
  if (sel.time) descParts.push(`Время суда: ${sel.time.slice(0, 2)}:${sel.time.slice(2)} (${zoneLabel})`);
  const judge = b.judge || b.judge_reporter || "";
  if (judge) descParts.push(`Судья: ${judge}`);
  if (c.plaintiff) descParts.push(`Истец: ${c.plaintiff}`);
  if (c.defendant) descParts.push(`Ответчик: ${c.defendant}`);
  if (c.category) descParts.push(`Категория: ${c.category}`);
  const courtLink = calBuildCourtLink(sel);
  if (courtLink) descParts.push(`Карточка суда: ${courtLink}`);
  if (descParts.length) lines.push(`DESCRIPTION:${icsEscape(descParts.join("\n"))}`);
  lines.push(`URL:${siteBaseUrl()}/sberbank_dashboard.html`);
  lines.push("END:VEVENT");
  return lines;
}
// Обёртка VCALENDAR. Склейка строк — строго CRLF (RFC 5545), каждая строка
// свёрнута по 75 октетов. События в UTC: фиксированный VTIMEZONE не нужен.
function buildIcs(veventLines, tzid, calName) {
  const lines = [
    "BEGIN:VCALENDAR",
    "VERSION:2.0",
    "PRODID:-//delosud//dashboard-calendar//RU",
    "CALSCALE:GREGORIAN",
    "METHOD:PUBLISH",
    `X-WR-CALNAME:${icsEscape(calName)}`,
    `X-WR-TIMEZONE:${tzid}`,
    "REFRESH-INTERVAL;VALUE=DURATION:PT6H",
    "X-PUBLISHED-TTL:PT6H",
    ...veventLines,
    "END:VCALENDAR",
  ];
  return lines.map(icsFold).join("\r\n") + "\r\n";
}

// Тело ответа /subscribe: при живой привязке к профилю гидратация идёт
// ПРОФИЛЬНЫМ набором — снимок sub.watchlist заморожен на момент привязки и
// мог отстать. Поле profile_id в ответе — самовосстановление связки после
// чистки localStorage: клиент без profile_id принимает его и переустанавливает.
// Профиль не прочитался → profile_id не отдаём (клиент не должен вставать
// на мёртвую связку), watchlist — прежний снимок.
async function subscribeResponseBody(env, sub) {
  const body = {
    ok: true,
    watchlist: Array.isArray(sub.watchlist) ? sub.watchlist : [],
  };
  if (sub.profile_id) {
    const profile = await getProfile(env, sub.profile_id, { use: true });
    if (profile) {
      body.watchlist = Array.isArray(profile.watchlist) ? profile.watchlist : [];
      body.profile_id = sub.profile_id;
      body.profile_updated_at =
        typeof profile.updated_at === "number" ? profile.updated_at : 0;
    }
  }
  return body;
}

async function handleSubscribe(request, env) {
  const origin = request.headers.get("Origin") || "";
  try {
    const sub = await request.json();
    if (!sub.endpoint) {
      return new Response("Bad Request", { status: 400 });
    }
    // profile_id присылает новый фронт (из localStorage устройства) — это
    // чинит ротацию endpoint: свежая KV-запись привязывается к профилю сразу.
    // Мусорный формат снимаем ДО переноса prev-полей, чтобы сработал перенос.
    if (sub.profile_id !== undefined && !looksLikeProfileId(sub.profile_id)) {
      delete sub.profile_id;
    }
    const key = endpointToKey(sub.endpoint);
    // Сохраняем флаги, проставленные пользователем ранее — иначе любое
    // освежение подписки (которое PWA делает при каждой загрузке) стирает
    // их: is_owner сломает фильтр тестовых push, watchlist обнулит
    // персональную фильтрацию дайджеста.
    let prev = null;
    const existing = await env.PUSH_SUBSCRIPTIONS.get(key);
    if (existing) {
      try {
        prev = JSON.parse(existing);
        if (prev.is_owner === true) sub.is_owner = true;
        if (Array.isArray(prev.watchlist)) sub.watchlist = prev.watchlist;
        if (prev.created_at) sub.created_at = prev.created_at;
        if (prev.last_watchlist_update_at) {
          sub.last_watchlist_update_at = prev.last_watchlist_update_at;
        }
        if (typeof prev.label === "string") sub.label = prev.label;
        // Связка с профилем переживает /subscribe без profile_id в body:
        // старый закэшированный фронт (?v≤177) поле не шлёт, но рвать
        // синхронизацию устройства он не должен.
        if (typeof prev.profile_id === "string" && !sub.profile_id) {
          sub.profile_id = prev.profile_id;
        }
      } catch (_) { /* игнор: невалидный JSON в KV — перезапишем */ }
    }
    // Метаданные для админки: устройство, когда создана, когда последний
    // раз заходил юрист в PWA. created_at ставим только при первом субскрайбе,
    // last_seen_at обновляем на каждом /subscribe (PWA дёргает его при открытии).
    sub.user_agent = request.headers.get("User-Agent") || "";
    // Экономия KV writes (free-tier 1000/день на аккаунт, инцидент 17.07.2026):
    // если подписка не изменилась и last_seen_at свежее 12 часов — put
    // пропускаем. Гранулярность 12 ч безвредна: бейдж «⏳ истекает» смотрит
    // на 45 дней, KV-TTL 60 дней освежится первым же открытием после окна.
    // Смена привязки к профилю (после переноса из prev выше неравенство
    // возможно только при НОВОЙ/другой привязке от клиента) гейт пробивает.
    if (prev && prev.endpoint === sub.endpoint
        && JSON.stringify(prev.keys || null) === JSON.stringify(sub.keys || null)
        && prev.user_agent === sub.user_agent
        && (prev.profile_id || null) === (sub.profile_id || null)
        && prev.last_seen_at
        && Date.now() - Date.parse(prev.last_seen_at) < 12 * 3600 * 1000) {
      return new Response(JSON.stringify(await subscribeResponseBody(env, prev)), {
        headers: { "Content-Type": "application/json", ...corsHeaders(origin) },
      });
    }
    if (!sub.created_at) sub.created_at = new Date().toISOString();
    sub.last_seen_at = new Date().toISOString();
    // TTL 60 дней — браузер обновит подписку сам при следующем открытии
    await env.PUSH_SUBSCRIPTIONS.put(key, JSON.stringify(sub), {
      expirationTtl: KV_SUB_TTL_SEC,
    });
    console.log(`Подписка сохранена: ${key}${sub.is_owner ? " (owner)" : ""}`);
    // Возвращаем сохранённый watchlist — клиент использует его при первой
    // загрузке после переустановки PWA, чтобы восстановить локальный список
    // отслеживаемых дел без принуждения юриста кликать звёздочки заново.
    return new Response(JSON.stringify(await subscribeResponseBody(env, sub)), {
      headers: { "Content-Type": "application/json", ...corsHeaders(origin) },
    });
  } catch (e) {
    console.error("subscribe error:", e);
    return new Response("Error", { status: 500 });
  }
}

async function handleSetWatchlist(request, env) {
  const origin = request.headers.get("Origin") || "";
  try {
    const body = await request.json();
    const endpoint = body.endpoint;
    const watchlist = body.watchlist;
    if (!endpoint || typeof endpoint !== "string" || !Array.isArray(watchlist)) {
      return new Response("Bad Request", {
        status: 400,
        headers: corsHeaders(origin),
      });
    }
    // Чистим: только строки, обрезаем длину, дедупим. Без auth — защита
    // через привязку к существующему endpoint: чужой endpoint узнать
    // нельзя, а перезаписать запись чужого юриста — только зная его.
    const cleaned = sanitizeWatchlistInput(watchlist);
    const key = endpointToKey(endpoint);
    const existing = await env.PUSH_SUBSCRIPTIONS.get(key);
    if (!existing) {
      return new Response(
        JSON.stringify({ ok: false, error: "subscription_not_found" }),
        {
          status: 404,
          headers: { "Content-Type": "application/json", ...corsHeaders(origin) },
        }
      );
    }
    // Канонизация: апел./касс./hybrid → канон. FI-ID. Если cases.json
    // недоступен (edge cache промахнулся + ошибка сети) — сохраняем cleaned
    // как есть, фильтр Python всё равно расширит через алиасы (Этап 4a).
    const aliasMap = await getAliasMapCached();
    const canonical = canonicalizeWatchlistArr(cleaned, aliasMap);
    const sub = JSON.parse(existing);
    // Устройство привязано к профилю → правка уходит в ОБЩИЙ набор (в т.ч.
    // со старого закэшированного фронта, не знающего о профилях). Снимок
    // sub.watchlist не трогаем — он заморожен на момент привязки. Профиль
    // удалён руками → старое поведение (запись в sub).
    // ⚠️ Пишем UNION, а не замену: сюда приходят клиенты без LWW (старый
    // закэшированный фронт ?v≤177, устройство после эвикции localStorage при
    // живом sub.profile_id) — полное зеркало ОДНОГО такого устройства
    // затирало бы звёзды, поставленные на других (разбор 26.08.2026).
    // Осознанная цена: снятие звезды с легаси-устройства до профиля не
    // доедет — снимается новым фронтом или админкой.
    if (sub.profile_id) {
      const profile = await getProfile(env, sub.profile_id, { use: true });
      if (profile) {
        const merged = canonicalizeWatchlistArr(
          unionWatchlists(profile.watchlist, canonical), aliasMap
        );
        await writeProfileWatchlist(env, sub.profile_id, profile, merged);
        console.log(
          `Watchlist профиля ${shortProfileId(sub.profile_id)}… union ` +
          `через /watchlist (${merged.length} дел): ${key}`
        );
        return new Response(
          JSON.stringify({ ok: true, count: merged.length, canonical: merged, target: "profile" }),
          { headers: { "Content-Type": "application/json", ...corsHeaders(origin) } }
        );
      }
    }
    sub.watchlist = canonical;
    sub.last_watchlist_update_at = new Date().toISOString();
    await env.PUSH_SUBSCRIPTIONS.put(key, JSON.stringify(sub), {
      expirationTtl: KV_SUB_TTL_SEC,
    });
    console.log(
      `Watchlist обновлён (${canonical.length} дел, ` +
      `${cleaned.length - canonical.length} алиасов схлопнуто): ${key}`
    );
    return new Response(
      JSON.stringify({ ok: true, count: canonical.length, canonical }),
      { headers: { "Content-Type": "application/json", ...corsHeaders(origin) } }
    );
  } catch (e) {
    console.error("watchlist error:", e);
    return new Response("Error", { status: 500, headers: corsHeaders(origin) });
  }
}

// ── Профили: связывание устройств и общий watchlist ──────────────────────────
// Контракт ошибок: все ожидаемые отказы — JSON с полем error
// (profile_not_found / code_not_found / conflict / subscription_not_found).
// Клиент сбрасывает связку ТОЛЬКО по явному profile_not_found; голый 404
// «Not Found» (старый Worker без этих роутов) — тихий фолбэк на легаси-путь,
// поэтому порядок деплоя фронт/Worker некритичен.

// Устройство А: «Получить код». Профиля ещё нет → он рождается из локального
// набора этого устройства; push-подписка (если есть) привязывается сразу.
async function handleProfileLinkCode(request, env) {
  const origin = request.headers.get("Origin") || "";
  try {
    const body = await request.json();
    let profileId = typeof body.profile_id === "string" ? body.profile_id : "";
    let profile = null;
    if (profileId) {
      if (!looksLikeProfileId(profileId)) {
        return new Response("Bad Request", { status: 400, headers: corsHeaders(origin) });
      }
      profile = await getProfile(env, profileId, { use: true });
      if (!profile) {
        return new Response(
          JSON.stringify({ ok: false, error: "profile_not_found" }),
          { status: 404, headers: { "Content-Type": "application/json", ...corsHeaders(origin) } }
        );
      }
    } else {
      profileId = crypto.randomUUID();
      const aliasMap = await getAliasMapCached();
      const canonical = canonicalizeWatchlistArr(sanitizeWatchlistInput(body.watchlist), aliasMap);
      profile = {
        schema_version: 1,
        watchlist: canonical,
        updated_at: Date.now(),
        created_at: new Date().toISOString(),
      };
      await putProfile(env, profileId, profile);
      await recordProfileUse(env, profileId);
      await attachSubToProfile(env, body.endpoint, profileId);
    }
    // Код: до 3 попыток при коллизии (31^6 ключей — почти невозможна, но
    // упереться в чужой ЖИВОЙ код на 10 минут было бы неприятно).
    let code = "";
    for (let i = 0; i < 3 && !code; i++) {
      const candidate = genPairCode();
      if (!(await env.PUSH_SUBSCRIPTIONS.get(paircodeKey(candidate)))) {
        code = candidate;
      }
    }
    if (!code) {
      return new Response("Error", { status: 500, headers: corsHeaders(origin) });
    }
    await env.PUSH_SUBSCRIPTIONS.put(
      paircodeKey(code),
      JSON.stringify({ profile_id: profileId, created_at: new Date().toISOString() }),
      { expirationTtl: PAIR_CODE_TTL_SEC }
    );
    console.log(`Код связывания создан для профиля ${shortProfileId(profileId)}…`);
    return new Response(JSON.stringify({
      ok: true,
      profile_id: profileId,
      code,
      expires_in: PAIR_CODE_TTL_SEC,
      watchlist: Array.isArray(profile.watchlist) ? profile.watchlist : [],
      updated_at: typeof profile.updated_at === "number" ? profile.updated_at : 0,
    }), { headers: { "Content-Type": "application/json", ...corsHeaders(origin) } });
  } catch (e) {
    console.error("profile/link-code error:", e);
    return new Response("Error", { status: 500, headers: corsHeaders(origin) });
  }
}

// Устройство Б: «Ввести код». Наборы сливаются union'ом — ПЕРВОЕ связывание
// не должно терять ничьи звёзды; дальше работает полное зеркало (LWW).
async function handleProfileLink(request, env) {
  const origin = request.headers.get("Origin") || "";
  try {
    const body = await request.json();
    const code = normalizePairCode(body.code);
    if (!code) {
      return new Response("Bad Request", { status: 400, headers: corsHeaders(origin) });
    }
    const rawPair = await env.PUSH_SUBSCRIPTIONS.get(paircodeKey(code));
    if (!rawPair) {
      return new Response(
        JSON.stringify({ ok: false, error: "code_not_found" }),
        { status: 404, headers: { "Content-Type": "application/json", ...corsHeaders(origin) } }
      );
    }
    let profileId = "";
    try { profileId = (JSON.parse(rawPair) || {}).profile_id || ""; } catch (_) { /* below */ }
    const profile = await getProfile(env, profileId, { use: true });
    if (!profile) {
      return new Response(
        JSON.stringify({ ok: false, error: "profile_not_found" }),
        { status: 404, headers: { "Content-Type": "application/json", ...corsHeaders(origin) } }
      );
    }
    const aliasMap = await getAliasMapCached();
    const merged = canonicalizeWatchlistArr(
      unionWatchlists(profile.watchlist, sanitizeWatchlistInput(body.watchlist)),
      aliasMap
    );
    await writeProfileWatchlist(env, profileId, profile, merged);
    await env.PUSH_SUBSCRIPTIONS.delete(paircodeKey(code)); // одноразовость
    await attachSubToProfile(env, body.endpoint, profileId);
    console.log(
      `Устройство связано с профилем ${shortProfileId(profileId)}… (${merged.length} дел)`
    );
    return new Response(JSON.stringify({
      ok: true,
      profile_id: profileId,
      watchlist: merged,
      updated_at: profile.updated_at,
    }), { headers: { "Content-Type": "application/json", ...corsHeaders(origin) } });
  } catch (e) {
    console.error("profile/link error:", e);
    return new Response("Error", { status: 500, headers: corsHeaders(origin) });
  }
}

// Чтение профильного набора при загрузке страницы. POST, а не GET: profile_id
// — bearer-секрет, в URL/логах ему не место. Канонизации на чтении нет —
// клиент прогоняет номера через canonCaseNumber сам (как reconcile).
// Отдельная отметка активности — не чаще раза за сутки, без изменения набора.
async function handleProfileGet(request, env) {
  const origin = request.headers.get("Origin") || "";
  try {
    const body = await request.json();
    const profile = await getProfile(env, body.profile_id, { use: true });
    if (!profile) {
      return new Response(
        JSON.stringify({ ok: false, error: "profile_not_found" }),
        { status: 404, headers: { "Content-Type": "application/json", ...corsHeaders(origin) } }
      );
    }
    return new Response(JSON.stringify({
      ok: true,
      profile_id: body.profile_id,
      watchlist: Array.isArray(profile.watchlist) ? profile.watchlist : [],
      updated_at: typeof profile.updated_at === "number" ? profile.updated_at : 0,
    }), { headers: { "Content-Type": "application/json", ...corsHeaders(origin) } });
  } catch (e) {
    console.error("profile/get error:", e);
    return new Response("Error", { status: 500, headers: corsHeaders(origin) });
  }
}

// Запись профильного набора — ядро LWW. base_ts = updated_at, который клиент
// видел последним. Устаревший base_ts → 409 с серверным набором и БЕЗ записи:
// клиент накатывает тоглы своей сессии поверх и повторяет ровно один раз.
async function handleProfileSetWatchlist(request, env) {
  const origin = request.headers.get("Origin") || "";
  try {
    const body = await request.json();
    if (!Array.isArray(body.watchlist)) {
      return new Response("Bad Request", { status: 400, headers: corsHeaders(origin) });
    }
    const profile = await getProfile(env, body.profile_id, { use: true });
    if (!profile) {
      return new Response(
        JSON.stringify({ ok: false, error: "profile_not_found" }),
        { status: 404, headers: { "Content-Type": "application/json", ...corsHeaders(origin) } }
      );
    }
    const baseTs = Number(body.base_ts) || 0;
    if (typeof profile.updated_at === "number" && baseTs < profile.updated_at) {
      // Конфликт: набор менялся с другого устройства после base_ts клиента.
      return new Response(JSON.stringify({
        ok: false,
        error: "conflict",
        canonical: Array.isArray(profile.watchlist) ? profile.watchlist : [],
        updated_at: profile.updated_at,
      }), { status: 409, headers: { "Content-Type": "application/json", ...corsHeaders(origin) } });
    }
    const aliasMap = await getAliasMapCached();
    const canonical = canonicalizeWatchlistArr(sanitizeWatchlistInput(body.watchlist), aliasMap);
    await writeProfileWatchlist(env, body.profile_id, profile, canonical);
    console.log(
      `Watchlist профиля ${shortProfileId(body.profile_id)}… обновлён (${canonical.length} дел)`
    );
    return new Response(JSON.stringify({
      ok: true,
      count: canonical.length,
      canonical,
      updated_at: profile.updated_at,
    }), { headers: { "Content-Type": "application/json", ...corsHeaders(origin) } });
  } catch (e) {
    console.error("profile/watchlist error:", e);
    return new Response("Error", { status: 500, headers: corsHeaders(origin) });
  }
}

// Отвязать устройство: снять profile_id с его push-подписки. Профиль не
// трогаем — он живёт для остальных устройств. Устройство «уносит» текущий
// набор в собственную запись (замороженный снимок sub.watchlist к этому
// моменту мог отстать на месяцы). Устройство без push этот эндпоинт не
// зовёт — оно чистит только localStorage.
async function handleProfileUnlink(request, env) {
  const origin = request.headers.get("Origin") || "";
  try {
    const body = await request.json();
    const endpoint = body.endpoint;
    if (!endpoint || typeof endpoint !== "string") {
      return new Response("Bad Request", { status: 400, headers: corsHeaders(origin) });
    }
    const key = endpointToKey(endpoint);
    const existing = await env.PUSH_SUBSCRIPTIONS.get(key);
    if (!existing) {
      return new Response(
        JSON.stringify({ ok: false, error: "subscription_not_found" }),
        { status: 404, headers: { "Content-Type": "application/json", ...corsHeaders(origin) } }
      );
    }
    const sub = JSON.parse(existing);
    if (sub.profile_id) await getProfile(env, sub.profile_id, { use: true });
    delete sub.profile_id;
    if (Array.isArray(body.watchlist)) {
      const aliasMap = await getAliasMapCached();
      sub.watchlist = canonicalizeWatchlistArr(sanitizeWatchlistInput(body.watchlist), aliasMap);
      sub.last_watchlist_update_at = new Date().toISOString();
    }
    await env.PUSH_SUBSCRIPTIONS.put(key, JSON.stringify(sub), {
      expirationTtl: KV_SUB_TTL_SEC,
    });
    console.log(`Устройство отвязано от профиля: ${key}`);
    return new Response(JSON.stringify({ ok: true }), {
      headers: { "Content-Type": "application/json", ...corsHeaders(origin) },
    });
  } catch (e) {
    console.error("profile/unlink error:", e);
    return new Response("Error", { status: 500, headers: corsHeaders(origin) });
  }
}

// Выдача/перевыпуск токена календарного фида. Auth — profile_id в body
// (bearer, как у соседних /profile/*). Без profile_id создаёт профиль из
// body.watchlist (зеркало ветки handleProfileLinkCode) — юристу без профиля
// не нужен обходной путь через код связывания. Идемпотентен: повторный
// вызов возвращает существующий токен; активность отмечается отдельно раз
// в сутки. regenerate:true —
// перевыпуск (старая ссылка перестаёт работать).
async function handleProfileCalendarToken(request, env) {
  const origin = request.headers.get("Origin") || "";
  try {
    const body = await request.json();
    let profileId = typeof body.profile_id === "string" ? body.profile_id : "";
    let profile = null;
    if (profileId) {
      if (!looksLikeProfileId(profileId)) {
        return new Response("Bad Request", { status: 400, headers: corsHeaders(origin) });
      }
      profile = await getProfile(env, profileId, { use: true });
      if (!profile) {
        return new Response(
          JSON.stringify({ ok: false, error: "profile_not_found" }),
          { status: 404, headers: { "Content-Type": "application/json", ...corsHeaders(origin) } }
        );
      }
    } else {
      profileId = crypto.randomUUID();
      const aliasMap = await getAliasMapCached();
      const canonical = canonicalizeWatchlistArr(sanitizeWatchlistInput(body.watchlist), aliasMap);
      profile = {
        schema_version: 1,
        watchlist: canonical,
        updated_at: Date.now(),
        created_at: new Date().toISOString(),
      };
      await putProfile(env, profileId, profile);
      await recordProfileUse(env, profileId);
      await attachSubToProfile(env, body.endpoint, profileId);
    }
    let token = typeof profile.feed_token === "string" ? profile.feed_token : "";
    if (!token || body.regenerate === true) {
      const oldToken = token;
      token = crypto.randomUUID();
      // Индекс без TTL: чтение календарём поддерживает профиль. Индекс
      // удаляется при перевыпуске или окончательной очистке профиля.
      await env.PUSH_SUBSCRIPTIONS.put(
        feedTokenKey(token),
        JSON.stringify({ profile_id: profileId, created_at: new Date().toISOString() })
      );
      if (oldToken) await env.PUSH_SUBSCRIPTIONS.delete(feedTokenKey(oldToken));
      // ⚠️ putProfile, НЕ writeProfileWatchlist: updated_at — LWW-штамп
      // watchlist'а, токен фида его не трогает (см. шапку блока профилей).
      profile.feed_token = token;
      profile.feed_token_created_at = new Date().toISOString();
      await putProfile(env, profileId, profile);
      console.log(
        `Токен календаря ${oldToken ? "перевыпущен" : "выдан"} для профиля ${shortProfileId(profileId)}… (${token.slice(0, 8)}…)`
      );
    }
    return new Response(JSON.stringify({
      ok: true,
      profile_id: profileId,
      token,
      path: `/calendar/${token}.ics`,
      updated_at: typeof profile.updated_at === "number" ? profile.updated_at : 0,
    }), { headers: { "Content-Type": "application/json", ...corsHeaders(origin) } });
  } catch (e) {
    console.error("profile/calendar-token error:", e);
    return new Response("Error", { status: 500, headers: corsHeaders(origin) });
  }
}

// Сам фид: GET /calendar/<token>.ics. Зовётся календарным клиентом (без
// Origin — CORS не нужен). 404 — отозванный/битый токен (клиент честно
// покажет ошибку подписки после перевыпуска).
async function handleCalendarFeed(request, env, token) {
  try {
    const rawIdx = await env.PUSH_SUBSCRIPTIONS.get(feedTokenKey(token));
    if (!rawIdx) return new Response("Not Found", { status: 404 });
    let profileId = "";
    try { profileId = (JSON.parse(rawIdx) || {}).profile_id || ""; } catch (_) { /* ниже */ }
    const profile = await getProfile(env, profileId, { use: true, calendarToken: token });
    // Страховка на недоудалённый старый индекс: токен обязан совпадать с
    // актуальным в профиле.
    if (!profile || profile.feed_token !== token) {
      return new Response("Not Found", { status: 404 });
    }
    const tzid = calTzid();
    const host = new URL(request.url).hostname;
    const watch = Array.isArray(profile.watchlist) ? profile.watchlist : [];
    const icsHeaders = {
      "Content-Type": "text/calendar; charset=utf-8",
      // private: в URL токен, shared-кэшам ответ не отдавать. 15 минут
      // гасят и KV reads, и «взбесившийся» клиент с частым поллингом.
      "Cache-Control": "private, max-age=900",
      "Content-Disposition": 'inline; filename="moi-zasedaniya.ics"',
    };
    if (!watch.length) {
      // Пустой watchlist → валидный ПУСТОЙ календарь (200): подписка у
      // клиента не считается битой, звёзды появятся — появятся и события.
      return new Response(buildIcs([], tzid, calFeedName()), { headers: icsHeaders });
    }
    const casesJson = await fetchJsonCached(adminPageConfig().casesUrl);
    if (!casesJson) {
      // Пустой календарь отдавать НЕЛЬЗЯ — клиент сотрёт события юриста.
      // 503 + Retry-After: клиенты хранят последнюю успешную копию.
      return new Response("Service Unavailable", {
        status: 503,
        headers: { "Retry-After": "3600" },
      });
    }
    const watchSet = new Set(watch);
    // Композитные каноны «домен|номер» — звёзды трека «Иски банка»: тянем
    // второй файл только когда они есть; его отказ фид не валит.
    let bankCases = [];
    if (watch.some((w) => w.includes("|"))) {
      const bankJson = await fetchJsonCached(adminPageConfig().bankUrl);
      bankCases = Array.isArray(bankJson?.cases) ? bankJson.cases : [];
    }
    const veventLines = [];
    for (const c of (Array.isArray(casesJson.cases) ? casesJson.cases : [])) {
      if (!watchSet.has(wnBareCaseNumber(c.id))) continue;
      const sel = calSelectHearing(c, casesJson.region);
      if (sel && calCaseIncluded(sel, calTodayYmd(Date.now(), sel.timezone))) {
        veventLines.push(...buildVevent(sel, c, host, tzid));
      }
    }
    for (const c of bankCases) {
      const dom = String((c.first_instance || {}).court_domain || "").trim();
      if (!watchSet.has(`${dom}|${wnBareCaseNumber(c.id)}`)) continue;
      const sel = calSelectHearing(c, casesJson.region);
      if (sel && calCaseIncluded(sel, calTodayYmd(Date.now(), sel.timezone))) {
        veventLines.push(...buildVevent(sel, c, host, tzid));
      }
    }
    return new Response(buildIcs(veventLines, tzid, calFeedName()), { headers: icsHeaders });
  } catch (e) {
    console.error("calendar feed error:", e);
    return new Response("Error", { status: 500 });
  }
}

async function handleUnsubscribe(request, env) {
  // Удалить подписку из KV. Используется автоочисткой из Python: при
  // получении 410/404 от push-сервиса (FCM/Mozilla/APNs) подписка мёртвая и
  // её надо вычистить, иначе она будет ронять каждый прогон. Авторизация
  // через PUSH_SECRET — тот же шаблон, что и /subscriptions.
  const auth = request.headers.get("Authorization") || "";
  if (!env.PUSH_SECRET || auth !== `Bearer ${env.PUSH_SECRET}`) {
    return new Response("Unauthorized", { status: 401 });
  }
  try {
    const body = await request.json();
    const endpoint = body && body.endpoint;
    if (!endpoint || typeof endpoint !== "string") {
      return new Response("Bad Request", { status: 400 });
    }
    const key = endpointToKey(endpoint);
    const existed = await env.PUSH_SUBSCRIPTIONS.get(key);
    await env.PUSH_SUBSCRIPTIONS.delete(key);
    console.log(`Подписка удалена: ${key} (${existed ? "была" : "не было"})`);
    return new Response(JSON.stringify({ ok: true, existed: !!existed }), {
      headers: { "Content-Type": "application/json" },
    });
  } catch (e) {
    console.error("unsubscribe error:", e);
    return new Response("Error", { status: 500 });
  }
}

async function handleListSubscriptions(request, env) {
  const auth = request.headers.get("Authorization") || "";
  if (!env.PUSH_SECRET || auth !== `Bearer ${env.PUSH_SECRET}`) {
    return new Response("Unauthorized", { status: 401 });
  }
  try {
    const url = new URL(request.url);
    const ownerOnly = url.searchParams.get("role") === "owner";
    const list = { keys: await allKvKeys(env, "sub:") };
    const subs = await Promise.all(
      list.keys.map(async (k) => {
        const val = await env.PUSH_SUBSCRIPTIONS.get(k.name);
        return val ? JSON.parse(val) : null;
      })
    );
    // Фильтр owner: только подписки, помеченные через POST /mark-owner.
    // Поле is_owner добавляется на запись в KV, в push-payload не уходит.
    const filtered = subs.filter((s) => {
      if (!s) return false;
      return ownerOnly ? s.is_owner === true : true;
    });
    // Привязанным подпискам подставляем ПРОФИЛЬНЫЙ watchlist (замороженный
    // снимок sub.watchlist мог отстать) — delivery.py о профилях не знает.
    await resolveProfilesInto(env, filtered);
    return new Response(JSON.stringify(filtered), {
      headers: { "Content-Type": "application/json" },
    });
  } catch (e) {
    console.error("list error:", e);
    return new Response("Error", { status: 500 });
  }
}

async function handleMarkOwner(request, env) {
  const origin = request.headers.get("Origin") || "";
  const auth = request.headers.get("Authorization") || "";
  if (!env.OWNER_SECRET || auth !== `Bearer ${env.OWNER_SECRET}`) {
    return new Response("Unauthorized", {
      status: 401,
      headers: corsHeaders(origin),
    });
  }
  try {
    const body = await request.json();
    const endpoint = body.endpoint;
    if (!endpoint || typeof endpoint !== "string") {
      return new Response("Bad Request", {
        status: 400,
        headers: corsHeaders(origin),
      });
    }
    const key = endpointToKey(endpoint);
    const existing = await env.PUSH_SUBSCRIPTIONS.get(key);
    if (!existing) {
      // Подписка не зарегистрирована — попросим клиент сначала /subscribe.
      return new Response(
        JSON.stringify({ ok: false, error: "subscription_not_found" }),
        {
          status: 404,
          headers: { "Content-Type": "application/json", ...corsHeaders(origin) },
        }
      );
    }
    const sub = JSON.parse(existing);
    sub.is_owner = true;
    await env.PUSH_SUBSCRIPTIONS.put(key, JSON.stringify(sub), {
      expirationTtl: KV_SUB_TTL_SEC,
    });
    console.log(`Подписка помечена как owner: ${key}`);
    return new Response(JSON.stringify({ ok: true }), {
      headers: { "Content-Type": "application/json", ...corsHeaders(origin) },
    });
  } catch (e) {
    console.error("mark-owner error:", e);
    return new Response("Error", { status: 500, headers: corsHeaders(origin) });
  }
}

// ── Живой лог прогона ────────────────────────────────────────────────────────
// Канал общий для двух отправителей (одновременно они не работают — Mac спит;
// если бы работали, current/prev пинг-понговали бы ротацией по run_id):
// - GitHub Actions (scripts/gh_progress_pusher.py, source="github") — весь
//   лог основного прогона update_cases.yml, батчами;
// - Mac-резерв (ops/mac-local-run/parse_and_push.sh → progress_pusher.py,
//   без source) — только вехи парсинга.
// Auth — низкопривилегированный PROGRESS_SECRET (умеет ТОЛЬКО дописывать
// строки прогресса, доступа к подпискам/делам не даёт) ИЛИ PUSH_SECRET (он
// уже есть в GitHub secrets и привилегированнее — ничего не ослабляет).
// Ключи progress:* не пересекаются с подписками — все выборки подписок идут
// по префиксу "sub:".
async function handleRunProgress(request, env) {
  const auth = request.headers.get("Authorization") || "";
  const okProgress = env.PROGRESS_SECRET && auth === `Bearer ${env.PROGRESS_SECRET}`;
  const okPush = env.PUSH_SECRET && auth === `Bearer ${env.PUSH_SECRET}`;
  if (!okProgress && !okPush) {
    return new Response("Unauthorized", { status: 401 });
  }
  try {
    const body = await request.json();
    const runId = String(body.run_id || "");
    const newLines = Array.isArray(body.lines)
      ? body.lines.map(String).slice(0, 100)
      : [];
    if (!runId) return new Response("Bad Request", { status: 400 });
    // Источник прогона: старый Mac-пушер поля не шлёт → "mac" (обратная
    // совместимость), gh_progress_pusher.py шлёт "github" + link на run.
    const source = body.source === "github" ? "github" : "mac";
    const link = (typeof body.link === "string" && /^https:\/\//.test(body.link))
      ? body.link.slice(0, 300)
      : "";

    const now = new Date().toISOString();
    const raw = await env.PUSH_SUBSCRIPTIONS.get("progress:current");
    let cur = null;
    try { cur = raw ? JSON.parse(raw) : null; } catch (_) { cur = null; }

    if (cur && cur.run_id !== runId) {
      // Начался новый прогон — прежний уезжает в progress:prev.
      await env.PUSH_SUBSCRIPTIONS.put("progress:prev", JSON.stringify(cur), {
        expirationTtl: 14 * 24 * 3600,
      });
      cur = null;
    }
    if (!cur) cur = { run_id: runId, started_at: now, lines: [], source };
    if (link && !cur.link) cur.link = link;
    // Cap 1000 (было 300): облачный прогон шлёт весь лог (~350 строк INFO);
    // DEBUG-прогон срежет ранние строки — админка мягко деградирует.
    cur.lines = cur.lines.concat(newLines).slice(-1000);
    cur.updated_at = now;
    if (body.done === true) cur.done = true;
    await env.PUSH_SUBSCRIPTIONS.put("progress:current", JSON.stringify(cur), {
      expirationTtl: 14 * 24 * 3600,
    });
    return new Response(JSON.stringify({ ok: true, total: cur.lines.length }), {
      headers: { "Content-Type": "application/json" },
    });
  } catch (e) {
    console.error("run-progress error:", e);
    return new Response("Error", { status: 500 });
  }
}

// JSON для блока «🛰 Парсинг» в админке: текущий и предыдущий прогон.
// Доступен и оператору: живой лог импорт-прогона — его обратная связь.
async function handleAdminRunProgress(request, env) {
  const gate = requireAdminRole(request, env, ["owner", "operator"]);
  if (gate.error) return gate.error;
  try {
    const [curRaw, prevRaw] = await Promise.all([
      env.PUSH_SUBSCRIPTIONS.get("progress:current"),
      env.PUSH_SUBSCRIPTIONS.get("progress:prev"),
    ]);
    const parse = (s) => {
      try { return s ? JSON.parse(s) : null; } catch (_) { return null; }
    };
    return new Response(
      JSON.stringify({ current: parse(curRaw), prev: parse(prevRaw) }),
      { headers: { "Content-Type": "application/json; charset=utf-8" } }
    );
  } catch (e) {
    console.error("admin/run-progress error:", e);
    return new Response("Error", { status: 500 });
  }
}

// ── Админка подписчиков ───────────────────────────────────────────────────────

// Роли админки (с 16.07.2026, тиражирование): owner — юрист-владелец
// (OWNER_SECRET, всё как раньше), operator — сопровождающий капчёвого суда
// (общий OPERATOR_SECRET на ~14 человек; имя оператора — поле формы импорта,
// доверительное, не аутентификация). Оператор видит статус/здоровье/живой
// лог/импорт; подписчики и запуски прогонов закрыты И на сервере (не только
// в UI). OPERATOR_SECRET не задан (ХМАО-инстанс) → роль неактивна.
function resolveAdminRole(request, env) {
  const url = new URL(request.url);
  const secret = url.searchParams.get("secret") || "";
  if (!secret) return null;
  if (env.OWNER_SECRET && secret === env.OWNER_SECRET) return "owner";
  if (env.OPERATOR_SECRET && String(env.OPERATOR_SECRET).length > 0
      && secret === env.OPERATOR_SECRET) return "operator";
  return null;
}
// Общий гейт: чужой/пустой секрет → 401, валидный секрет без нужной роли
// (оператор на owner-эндпоинте) → 403. Возвращает {role} либо {error}.
function requireAdminRole(request, env, roles) {
  const role = resolveAdminRole(request, env);
  if (role && roles.includes(role)) return { role };
  return {
    error: new Response(role ? "Forbidden" : "Unauthorized",
      { status: role ? 403 : 401 }),
  };
}

// Возвращает JSON со всеми подписками (как /subscriptions, но авторизация
// через ?secret=<OWNER_SECRET> в URL — чтобы HTML-страница могла дёрнуть
// данные без хранения PUSH_SECRET в JS-коде в браузере).
// Отправитель может обновить журнал своей территории. Просмотр доступен владельцу.
async function handlePushJournal(request, env) {
  const headers = { "Cache-Control": "private, no-store", "Vary": "Authorization",
                    "Content-Type": "application/json; charset=utf-8" };
  const reply = (value, status) => new Response(JSON.stringify(value), { headers, status });
  const bearer = request.headers.get("Authorization");
  const key = "admin:last-push-journal";
  if (request.method === "GET") {
    if (!env.OWNER_SECRET || bearer !== "Bearer " + env.OWNER_SECRET) {
      return reply({ error: "unauthorized" }, 401);
    }
    const journal = await env.PUSH_SUBSCRIPTIONS.get(key);
    return journal ? new Response(journal, { headers }) : reply({ error: "no_journal" }, 404);
  }
  if (request.method !== "POST") return reply({ error: "method_not_allowed" }, 405);
  if (!env.PUSH_SECRET || bearer !== "Bearer " + env.PUSH_SECRET) {
    return reply({ error: "unauthorized" }, 401);
  }
  const repos = { "SelivanovAS/dashboard": "hmao", "SelivanovAS/dashboard-ural": "sverdlovsk_yanao",
    "SelivanovAS/dashboard-bashkortostan": "bashkortostan", "SelivanovAS/dashboard-tyumen": "tyumen" };
  const maxBytes = 4 * 1024 * 1024;
  if (Number(request.headers.get("Content-Length")) > maxBytes) return reply({ error: "too_large" }, 413);
  const raw = await request.arrayBuffer();
  if (raw.byteLength > maxBytes) return reply({ error: "too_large" }, 413);
  let row;
  try { row = JSON.parse(new TextDecoder().decode(raw)); }
  catch { return reply({ error: "invalid_json" }, 400); }
  const region = repos[env.GH_REPO || "SelivanovAS/dashboard"];
  if (!region || row?.region !== region || row.version !== 1 || !Array.isArray(row.items) ||
      !Number.isFinite(Date.parse(row.generated_at))) return reply({ error: "invalid_journal" }, 400);
  const previous = await env.PUSH_SUBSCRIPTIONS.get(key, "json");
  if (previous && Date.parse(previous.generated_at) > Date.parse(row.generated_at)) {
    return reply({ status: "superseded" }, 200);
  }
  await env.PUSH_SUBSCRIPTIONS.put(key, JSON.stringify(row));
  return reply({ status: "stored" }, 200);
}

async function handleAdminData(request, env) {
  const gate = requireAdminRole(request, env, ["owner"]);
  if (gate.error) return gate.error;
  try {
    const list = { keys: await allKvKeys(env, "sub:") };
    const subs = await Promise.all(
      list.keys.map(async (k) => {
        const val = await env.PUSH_SUBSCRIPTIONS.get(k.name);
        return val ? JSON.parse(val) : null;
      })
    );
    // Не отдаём приватные части push-подписки (auth/p256dh) — админке они
    // не нужны, а светить через GET-параметр в URL secret лишний раз
    // не стоит.
    const present = subs.filter((s) => s);
    // Привязанным подпискам — профильный watchlist вместо снимка.
    await resolveProfilesInto(env, present);
    const safe = present
      .map((s) => ({
        endpoint: s.endpoint || "",
        is_owner: s.is_owner === true,
        watchlist: Array.isArray(s.watchlist) ? s.watchlist : [],
        user_agent: s.user_agent || "",
        label: typeof s.label === "string" ? s.label : "",
        created_at: s.created_at || "",
        last_seen_at: s.last_seen_at || "",
        last_watchlist_update_at: s.last_watchlist_update_at || "",
        profile_id: typeof s.profile_id === "string" ? s.profile_id : "",
      }));
    // Реестр профилей целиком — включая сирот без единой подписки (все
    // устройства отвязались/умерли): админке они видны read-only.
    const profList = { keys: await allKvKeys(env, "profile:") };
    const profileRows = (await Promise.all(
      profList.keys.map(async (k) => {
        const val = await env.PUSH_SUBSCRIPTIONS.get(k.name);
        if (!val) return null;
        try {
          const p = JSON.parse(val);
          const lifecycle = await profileLifecycleFields(env, k.name.slice("profile:".length));
          if (lifecycle.lifecycle_status === "expired") return null;
          return {
            profile_id: k.name.slice("profile:".length),
            watchlist: Array.isArray(p.watchlist) ? p.watchlist : [],
            updated_at: typeof p.updated_at === "number" ? p.updated_at : 0,
            created_at: p.created_at || "",
            // Признак календарной подписки: она заводит профиль БЕЗ push
            // (handleProfileCalendarToken) — то есть объясняет «сироту без
            // push-устройств». ⚠️ Сам feed_token НЕ отдаём: это bearer-ссылка
            // на .ics, а /admin/data открывается в браузере.
            has_feed: typeof p.feed_token === "string" && p.feed_token.length > 0,
            feed_token_created_at: p.feed_token_created_at || "",
            ...lifecycle,
          };
        } catch (_) { return null; }
      })
    )).filter((p) => p);
    // ⚠️ Ключ обёртки обязан быть именно «subs»: второй потребитель —
    // scripts/audit_watchlists.py — понимает {subs: [...]} (и понимал
    // прежний голый массив).
    return new Response(JSON.stringify({ subs: safe, profiles: profileRows }), {
      headers: { "Content-Type": "application/json; charset=utf-8" },
    });
  } catch (e) {
    console.error("admin/data error:", e);
    return new Response("Error", { status: 500 });
  }
}

// Явное восстановление владельцем считается использованием; простое
// открытие /admin/data никогда не оживляет удалённые профили.
async function handleAdminRestoreProfile(request, env) {
  const gate = requireAdminRole(request, env, ["owner"]);
  if (gate.error) return gate.error;
  try {
    const body = await request.json();
    if (!looksLikeProfileId(body.profile_id)) return new Response("Bad Request", { status: 400 });
    const profile = await getProfile(env, body.profile_id, { use: true });
    return new Response(JSON.stringify({ ok: !!profile }), {
      status: profile ? 200 : 404,
      headers: { "Content-Type": "application/json" },
    });
  } catch (_) {
    return new Response("Error", { status: 500 });
  }
}

// HTML-страница админки. Открывается напрямую в браузере по URL
// `/admin?secret=<OWNER_SECRET|OPERATOR_SECRET>`. Содержит inline-стили и JS,
// который тянет /admin/data (с тем же secret) и cases.json с GitHub Pages.
// Роль вшивается в страницу (ROLE) — операторский рендер прячет owner-блоки,
// но реальный запрет — на эндпоинтах (requireAdminRole).
async function handleAdmin(request, env) {
  const gate = requireAdminRole(request, env, ["owner", "operator"]);
  if (gate.error) return gate.error;
  // В браузере остаётся исходный ключ из ссылки, даже когда локальный API
  // проверяет его по региональному соответствию. Ключи не попадают в HTML.
  const html = renderAdminHtml(null, gate.role, adminPageConfig());
  return new Response(html, {
    headers: { "Content-Type": "text/html; charset=utf-8", "Cache-Control": "private, no-store", "Referrer-Policy": "no-referrer" },
  });
}

// Утилиты для /admin/<action> endpoints ПОДПИСОК: проверка secret + загрузка
// существующей подписки по endpoint. Только owner: label/watchlist/unsubscribe/
// test-push оперируют чужими push-подписками — оператору они закрыты.
async function adminAuthAndLoad(request, env) {
  const gate = requireAdminRole(request, env, ["owner"]);
  if (gate.error) return { error: gate.error };
  let body;
  try {
    body = await request.json();
  } catch (_) {
    return { error: new Response("Bad JSON", { status: 400 }) };
  }
  const endpoint = body && body.endpoint;
  if (!endpoint || typeof endpoint !== "string") {
    return { error: new Response("Bad Request: endpoint required", { status: 400 }) };
  }
  const key = endpointToKey(endpoint);
  const existing = await env.PUSH_SUBSCRIPTIONS.get(key);
  if (!existing) {
    return {
      error: new Response(
        JSON.stringify({ ok: false, error: "subscription_not_found" }),
        { status: 404, headers: { "Content-Type": "application/json" } }
      ),
    };
  }
  let sub;
  try {
    sub = JSON.parse(existing);
  } catch (_) {
    return { error: new Response("KV corrupt", { status: 500 }) };
  }
  return { sub, key, body };
}

// 1) Назначить/обновить label подписки (отображаемое имя «Иван», и т.п.).
async function handleAdminLabel(request, env) {
  const r = await adminAuthAndLoad(request, env);
  if (r.error) return r.error;
  const label = typeof r.body.label === "string" ? r.body.label.slice(0, 60).trim() : "";
  r.sub.label = label;
  await env.PUSH_SUBSCRIPTIONS.put(r.key, JSON.stringify(r.sub), {
    expirationTtl: KV_SUB_TTL_SEC,
  });
  return new Response(JSON.stringify({ ok: true, label }), {
    headers: { "Content-Type": "application/json" },
  });
}

// 3) Удалить подписку из KV (вместо очистки по 410 Gone).
async function handleAdminUnsubscribe(request, env) {
  const r = await adminAuthAndLoad(request, env);
  if (r.error) return r.error;
  await env.PUSH_SUBSCRIPTIONS.delete(r.key);
  return new Response(JSON.stringify({ ok: true }), {
    headers: { "Content-Type": "application/json" },
  });
}

// 4) Перезаписать watchlist чужой подписки (когда коллега не разобралась
// со звёздочками — админ ставит дела руками).
async function handleAdminWatchlist(request, env) {
  const r = await adminAuthAndLoad(request, env);
  if (r.error) return r.error;
  const wl = Array.isArray(r.body.watchlist) ? r.body.watchlist : null;
  if (!wl) {
    return new Response("Bad Request: watchlist must be array", { status: 400 });
  }
  const cleaned = sanitizeWatchlistInput(wl);
  // Канонизация — та же логика что в /watchlist (handleSetWatchlist).
  // Python (Этап 4b) сюда шлёт уже канон. версию; повторная канонизация
  // идемпотентна. Админ через UI может прислать апел./касс. номер —
  // схлопнем в канон.
  const aliasMap = await getAliasMapCached();
  const canonical = canonicalizeWatchlistArr(cleaned, aliasMap);
  // Подписка привязана к профилю → правим ОБЩИЙ набор. skip-if-equal
  // обязателен: canonicalize_kv_watchlists (Python) шлёт сюда по КАЖДОЙ
  // подписке профиля — без сравнения N устройств давали бы N одинаковых
  // writes при одном осмысленном.
  if (r.sub.profile_id) {
    const profile = await getProfile(env, r.sub.profile_id);
    if (profile) {
      const same =
        JSON.stringify([...(profile.watchlist || [])].sort()) ===
        JSON.stringify([...canonical].sort());
      // LWW-гард канонизации: Python шлёт wl_ts — штамп набора из своего
      // GET /subscriptions. Профиль успел обновиться (юрист кликал звёзды,
      // пока шла рассылка) → снимок устарел, пропускаем без записи —
      // следующий крон доканонизирует по свежему. Запросы БЕЗ wl_ts
      // (человек в модалке админки) — прежнее поведение: он правит
      // актуальный набор осознанно.
      const bodyTs = Number(r.body.wl_ts);
      const stale =
        Number.isFinite(bodyTs) && bodyTs > 0 &&
        typeof profile.updated_at === "number" &&
        bodyTs < profile.updated_at;
      if (stale) {
        console.log(
          `Watchlist профиля ${shortProfileId(r.sub.profile_id)}…: снимок ` +
          `устарел (wl_ts ${bodyTs} < ${profile.updated_at}), запись пропущена`
        );
        return new Response(
          JSON.stringify({ ok: true, skipped: "stale", count: canonical.length, canonical }),
          { headers: { "Content-Type": "application/json" } }
        );
      }
      if (!same) {
        await writeProfileWatchlist(env, r.sub.profile_id, profile, canonical);
      }
      return new Response(
        JSON.stringify({ ok: true, count: canonical.length, canonical }),
        { headers: { "Content-Type": "application/json" } }
      );
    }
  }
  r.sub.watchlist = canonical;
  r.sub.last_watchlist_update_at = new Date().toISOString();
  await env.PUSH_SUBSCRIPTIONS.put(r.key, JSON.stringify(r.sub), {
    expirationTtl: KV_SUB_TTL_SEC,
  });
  return new Response(
    JSON.stringify({ ok: true, count: canonical.length, canonical }),
    { headers: { "Content-Type": "application/json" } }
  );
}

// ── VAPID JWT для тестового push (RFC 8292) ──────────────────────────────────

// VAPID public key — публичный (известен Service Worker'у через
// applicationServerKey), не секретный. У каждой территории СВОЯ пара:
// public задаётся в [vars] wrangler.toml форка (VAPID_PUBLIC_KEY) и обязан
// совпадать с region_front.js фронта; фолбэк — ключ ХМАО-инстанса.
// Приватный — в secret `VAPID_PRIVATE_KEY` (PEM). Без него тест push → 503.
const VAPID_PUBLIC_KEY_DEFAULT = "BOQM36gf407_Ebe_r-eDOJ8pjrlhhFlNefhwzmZMRdpgj6DPogIkmcWWxzoeDSlK9fzdNanoMYBLEQfKHg9cHNU";
function vapidPublicKey() { return cfgVar("VAPID_PUBLIC_KEY", VAPID_PUBLIC_KEY_DEFAULT); }
const VAPID_SUB = "mailto:7selivanov.a@gmail.com";

function pemToArrayBuffer(pem) {
  const b64 = pem
    .replace(/-----BEGIN [^-]+-----/g, "")
    .replace(/-----END [^-]+-----/g, "")
    .replace(/\s/g, "");
  const bin = atob(b64);
  const buf = new Uint8Array(bin.length);
  for (let i = 0; i < bin.length; i++) buf[i] = bin.charCodeAt(i);
  return buf.buffer;
}
function b64urlString(s) {
  return btoa(s).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
}
function b64urlBytes(bytes) {
  let bin = "";
  for (let i = 0; i < bytes.length; i++) bin += String.fromCharCode(bytes[i]);
  return btoa(bin).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
}

async function buildVapidAuth(env, audience) {
  const pem = env.VAPID_PRIVATE_KEY;
  if (!pem) {
    throw new Error("VAPID_PRIVATE_KEY не настроен в Worker — выполни `wrangler secret put VAPID_PRIVATE_KEY`");
  }
  const key = await crypto.subtle.importKey(
    "pkcs8",
    pemToArrayBuffer(pem),
    { name: "ECDSA", namedCurve: "P-256" },
    false,
    ["sign"]
  );
  const header = b64urlString(JSON.stringify({ typ: "JWT", alg: "ES256" }));
  const claims = b64urlString(JSON.stringify({
    aud: audience,
    exp: Math.floor(Date.now() / 1000) + 12 * 3600,
    sub: VAPID_SUB,
  }));
  const data = new TextEncoder().encode(header + "." + claims);
  const sig = await crypto.subtle.sign(
    { name: "ECDSA", hash: "SHA-256" },
    key,
    data
  );
  const jwt = header + "." + claims + "." + b64urlBytes(new Uint8Array(sig));
  return { jwt, header: `vapid t=${jwt}, k=${vapidPublicKey()}` };
}

// 5) Тестовый push конкретной подписке. Без encryption: SW сам покажет
// дефолтное уведомление «СберСуд — есть обновления по делам». Этого
// достаточно чтобы убедиться, что push реально доходит до устройства.
async function handleAdminTestPush(request, env) {
  const r = await adminAuthAndLoad(request, env);
  if (r.error) return r.error;
  const endpoint = r.body.endpoint;
  let auth;
  try {
    const ep = new URL(endpoint);
    auth = await buildVapidAuth(env, ep.origin);
  } catch (e) {
    return new Response(
      JSON.stringify({ ok: false, error: e.message }),
      { status: 503, headers: { "Content-Type": "application/json" } }
    );
  }
  try {
    const res = await fetch(endpoint, {
      method: "POST",
      headers: {
        "TTL": "60",
        "Authorization": auth.header,
        "Content-Length": "0",
      },
    });
    if (res.status === 404 || res.status === 410) {
      // Подписка мертва — заодно почистим из KV.
      await env.PUSH_SUBSCRIPTIONS.delete(r.key);
      return new Response(
        JSON.stringify({ ok: false, error: "endpoint_dead", status: res.status, deleted: true }),
        { status: 200, headers: { "Content-Type": "application/json" } }
      );
    }
    if (!res.ok) {
      const text = await res.text().catch(() => "");
      return new Response(
        JSON.stringify({ ok: false, status: res.status, body: text.slice(0, 200) }),
        { status: 200, headers: { "Content-Type": "application/json" } }
      );
    }
    return new Response(JSON.stringify({ ok: true, status: res.status }), {
      headers: { "Content-Type": "application/json" },
    });
  } catch (e) {
    return new Response(
      JSON.stringify({ ok: false, error: String(e).slice(0, 200) }),
      { status: 500, headers: { "Content-Type": "application/json" } }
    );
  }
}

// ── Прогоны GitHub Actions для админки ──────────────────────────────────────

// Репозиторий инстанса (форк задаёт GH_REPO в [vars] wrangler.toml).
const GH_REPO_DEFAULT = "SelivanovAS/dashboard";
function ghRepoApi() { return "https://api.github.com/repos/" + cfgVar("GH_REPO", GH_REPO_DEFAULT); }

// Время крона инстанса (UTC, "Ч:ММ") — из [vars] wrangler.toml территории
// (CRON_UTC), держать в синхроне с [triggers].crons! Плитка «Автозапуск»
// в админке раньше врала: время было захардкожено (03:45 — расписание
// ХМАО до 15.07.2026). Фолбэк — текущий крон ХМАО-инстанса (03:30).
// ⛔ Пустой CRON_UTC = «крона нет» (флип на Mac-резерв 16.08.2026): держать в
// синхроне с [triggers].crons = []. Иначе плитка «Автозапуск» продолжала бы
// обещать «завтра в 08:30» при выключенном кроне — самая опасная ложь админки
// в дни блока, когда юрист как раз проверяет, ходит ли что-нибудь вообще.
function cronUtcParts() {
  // ⚠️ НЕ через cfgVar: тот подменяет фолбэком и ПУСТУЮ строку, а пустая
  // CRON_UTC — осознанное «крона нет». Первый настоящий флип (20.08.2026)
  // это и вскрыл: при crons = [] и CRON_UTC = "" плитка «Автозапуск»
  // обещала «завтра 08:30». Фолбэк — только когда переменной нет ВОВСЕ
  // (старый деплой без [vars]).
  const v = RUNTIME_ENV && RUNTIME_ENV.CRON_UTC;
  const raw = String(v === undefined || v === null ? "3:30" : v).trim();
  if (!raw) return null;
  const m = /^(\d{1,2}):(\d{2})$/.exec(raw);
  return m ? [Number(m[1]), Number(m[2])] : [3, 30];
}

// Ближайший запуск cron'а Worker'а с учётом праздников РФ — зеркалит
// scheduled(): день оценивается по МСК (UTC+3).
// Нерабочий ли СЕГОДНЯШНИЙ день (МСК, как считает крон в scheduled).
// Отдаётся админке в /admin/gh-runs: кнопка «Стандартный прогон» по нему
// решает, спрашивать ли «прогнать всё равно?». Свою копию календаря страница
// заводить не должна — их и так две (worker.js и textutil.py).
function todayNonWorking() {
  return isHoliday(new Date(Date.now() + 3 * 3600 * 1000));
}

function nextCronAt() {
  const parts = cronUtcParts();
  if (!parts) return null;          // крон выключен — обещать нечего
  const now = new Date();
  const [cronH, cronM] = parts;
  for (let i = 0; i < 30; i++) {
    const day = new Date(now.getTime() + i * 86400000);
    const fire = new Date(Date.UTC(
      day.getUTCFullYear(), day.getUTCMonth(), day.getUTCDate(), cronH, cronM, 0
    ));
    if (fire.getTime() <= now.getTime()) continue;
    const msk = new Date(fire.getTime() + 3 * 3600 * 1000);
    if (isHoliday(msk)) continue;
    return fire.toISOString();
  }
  return null;
}

// JSON для блока «🚀 Прогоны»: последние runs GitHub Actions. PAT остаётся
// на сервере — страница ходит сюда со своим секретом. Оператору тоже
// доступен: плитка «Последний прогон» и статус импорт-прогона.
async function handleAdminGhRuns(request, env) {
  const gate = requireAdminRole(request, env, ["owner", "operator"]);
  if (gate.error) return gate.error;
  if (env.LOCAL_JOBS) return Response.json(await env.LOCAL_JOBS.runs());
  const ghHeaders = {
    Authorization: `Bearer ${env.GITHUB_PAT}`,
    Accept: "application/vnd.github+json",
    "User-Agent": "CloudflareWorker",
  };
  const mapRun = (run) => ({
    name: run.name || "",
    path: run.path || "",
    status: run.status || "",
    conclusion: run.conclusion || "",
    run_started_at: run.run_started_at || "",
    updated_at: run.updated_at || "",
    html_url: run.html_url || "",
    run_number: run.run_number || 0,
    event: run.event || "",
  });
  try {
    // Общий список + отдельно последний запуск основного workflow: пары
    // «Тесты+Pages» от частых пушей вытесняют его из первых 20 runs, а
    // плитке «Последний прогон» нужен именно он.
    const [r, rMain, rMac] = await Promise.all([
      fetch(ghRepoApi() + "/actions/runs?per_page=20", { headers: ghHeaders }),
      fetch(ghRepoApi() + "/actions/workflows/update_cases.yml/runs?per_page=1", { headers: ghHeaders })
        .catch(() => null),
      // Mac-резерв (боевой путь с 19.08.2026): сам парсинг идёт на Mac и в
      // Actions не виден, но его пуш «(Mac-парсинг)» запускает
      // replay_on_push.yml — этот ран и есть след Mac-прогона (дайджест +
      // рассылка). Без него плитка «Последний прогон» показывала вчерашний
      // облачный и Mac-утро выглядело так, будто прогона не было.
      fetch(ghRepoApi() + "/actions/workflows/replay_on_push.yml/runs?per_page=1", { headers: ghHeaders })
        .catch(() => null),
    ]);
    if (!r.ok) {
      const text = await r.text().catch(() => "");
      return new Response(
        JSON.stringify({
          error: `GitHub ${r.status}`,
          detail: text.slice(0, 200),
          next_cron_at: nextCronAt(),
          today_non_working: todayNonWorking(),
        }),
        { status: 502, headers: { "Content-Type": "application/json; charset=utf-8" } }
      );
    }
    const j = await r.json();
    const runs = (j.workflow_runs || []).map(mapRun);
    let mainRun = null;
    if (rMain && rMain.ok) {
      const jm = await rMain.json().catch(() => null);
      if (jm && Array.isArray(jm.workflow_runs) && jm.workflow_runs.length) {
        mainRun = mapRun(jm.workflow_runs[0]);
      }
    }
    let macRun = null;
    if (rMac && rMac.ok) {
      const jc = await rMac.json().catch(() => null);
      if (jc && Array.isArray(jc.workflow_runs) && jc.workflow_runs.length) {
        macRun = mapRun(jc.workflow_runs[0]);
      }
    }
    if (mainRun) mainRun.source = "cloud";
    if (macRun) macRun.source = "mac";
    // Плитке «Последний прогон» нужен самый свежий, откуда бы он ни пришёл.
    const newer = (a, b) => {
      if (!a) return b;
      if (!b) return a;
      return String(a.run_started_at || "") >= String(b.run_started_at || "") ? a : b;
    };
    return new Response(
      JSON.stringify({
        runs, main_run: mainRun, last_run: newer(mainRun, macRun),
        next_cron_at: nextCronAt(),
        today_non_working: todayNonWorking(),
      }),
      { headers: { "Content-Type": "application/json; charset=utf-8" } }
    );
  } catch (e) {
    console.error("admin/gh-runs error:", e);
    return new Response(
      JSON.stringify({
        error: String(e).slice(0, 200), next_cron_at: null,
        today_non_working: todayNonWorking(),
      }),
      { status: 500, headers: { "Content-Type": "application/json; charset=utf-8" } }
    );
  }
}

// Белый список запуска workflow из админки: только эти файлы, только эти
// inputs и только этим ролям. Значения inputs — строки («true»/«false» для
// булевых — так требует GitHub REST API, тип из workflow_dispatch он
// приводит сам). Проверка roles здесь — РЕАЛЬНЫЙ запрет (оператор не может
// запустить полный прогон или Claude-дайджест), скрытие кнопок в UI — лишь UX.
const DISPATCH_WORKFLOWS = {
  "update_cases.yml": {
    inputs: new Set(["to_group", "smart_skip", "ignore_calendar"]),
    roles: ["owner"],
  },
  "test_digest.yml": {
    inputs: new Set([
      "to_group", "push_all", "llm_provider",
      "claude_model", "claude_effort", "gigachat_model", "openrouter_model",
      "llm_model", "commit_results",
    ]),
    roles: ["owner"],
  },
  "import_cases.yml": {
    inputs: new Set(["dump_key", "court_domain", "operator", "delo_id", "section"]),
    roles: ["owner", "operator"],
  },
  "add_cases.yml": {
    inputs: new Set(["job_key", "operator"]),
    roles: ["owner", "operator"],
  },
  // Пометка «лист не нужен»: обе роли (решение юриста 21.08.2026) — о
  // добровольном погашении долга узнаёт тот, кто ведёт дело, и ходить через
  // владельца ради одной галочки незачем. Имя отметившего пишется в саму
  // пометку, так что след остаётся.
  "mark_writ.yml": {
    inputs: new Set(["job_key", "operator"]),
    roles: ["owner", "operator"],
  },
};

// Один POST workflow_dispatch на GitHub API (ветка main). Общий для кнопок
// админки (handleAdminDispatch) и внутреннего диспатча импорта
// (handleAdminImportDump). Возвращает {ok} | {ok:false, error, detail}.
async function dispatchWorkflowOnGitHub(env, workflow, inputs) {
  if (env.VPS_DATA_REGION) {
    return { ok: false, error: "Данные территории ведутся на сервере. Облачный запуск отключён." };
  }
  if (env.WORKFLOW_DISPATCH) return env.WORKFLOW_DISPATCH(workflow, inputs);
  if (env.LOCAL_JOBS) return env.LOCAL_JOBS.dispatch(workflow, inputs);
  try {
    const r = await fetch(
      `${ghRepoApi()}/actions/workflows/${workflow}/dispatches`,
      {
        method: "POST",
        headers: {
          Authorization: `Bearer ${env.GITHUB_PAT}`,
          Accept: "application/vnd.github+json",
          "User-Agent": "CloudflareWorker",
        },
        body: JSON.stringify({ ref: "main", inputs }),
      }
    );
    if (r.status === 204) {
      console.log(`dispatch ok: ${workflow} ${JSON.stringify(inputs)}`);
      return { ok: true };
    }
    const text = await r.text().catch(() => "");
    return { ok: false, error: `GitHub ${r.status}`, detail: text.slice(0, 200) };
  } catch (e) {
    console.error(`dispatch ${workflow} error:`, e);
    return { ok: false, error: String(e).slice(0, 200) };
  }
}

// Запуск workflow по кнопке из админки (workflow_dispatch, ветка main).
async function handleAdminDispatch(request, env) {
  const gate = requireAdminRole(request, env, ["owner", "operator"]);
  if (gate.error) return gate.error;
  let body;
  try {
    body = await request.json();
  } catch (_) {
    return new Response("Bad JSON", { status: 400 });
  }
  const jsonHeaders = { "Content-Type": "application/json; charset=utf-8" };
  const workflow = String((body && body.workflow) || "");
  const allowed = DISPATCH_WORKFLOWS[workflow];
  if (!allowed) {
    return new Response(
      JSON.stringify({ ok: false, error: `workflow не в белом списке: ${workflow}` }),
      { status: 400, headers: jsonHeaders }
    );
  }
  if (!allowed.roles.includes(gate.role)) {
    return new Response(
      JSON.stringify({ ok: false, error: `роль ${gate.role} не может запускать ${workflow}` }),
      { status: 403, headers: jsonHeaders }
    );
  }
  const inputs = {};
  const src = body.inputs && typeof body.inputs === "object" ? body.inputs : {};
  for (const [k, v] of Object.entries(src)) {
    if (!allowed.inputs.has(k)) {
      return new Response(
        JSON.stringify({ ok: false, error: `input не разрешён: ${k}` }),
        { status: 400, headers: jsonHeaders }
      );
    }
    if (typeof v !== "string" || v.length > 100) {
      return new Response(
        JSON.stringify({ ok: false, error: `input ${k}: ожидается строка ≤100 символов` }),
        { status: 400, headers: jsonHeaders }
      );
    }
    inputs[k] = v;
  }
  const res = await dispatchWorkflowOnGitHub(env, workflow, inputs);
  if (res.ok) {
    return new Response(JSON.stringify({ ok: true }), { headers: jsonHeaders });
  }
  return new Response(JSON.stringify(res), {
    status: res.error && res.error.startsWith("GitHub") ? 502 : 500,
    headers: jsonHeaders,
  });
}

// ── Импорт дел капчёвых судов ────────────────────────────────────────────────
// Поток: оператор решает код на сайте суда → вставляет дамп выдачи в админку →
// POST /admin/import-dump кладёт дамп в KV (import:dump:<uuid>, TTL 72 ч),
// заводит запись журнала (import:log:<ts>|<uuid>, TTL 90 дн — пер-ключевой
// журнал, без гонок read-modify-write) и диспатчит import_cases.yml →
// Action забирает дамп GET /import-dump (Bearer PUSH_SECRET), гонит
// import_search_dump.py, коммитит cases.json и постит итог POST /import-result
// → страница поллит GET /admin/import-log и показывает оператору «+N».

// Тело дампа/задания живёт 72 ч: запас для повторов при недоступности
// суда или исполнителя, независимо от ежедневного расписания VPS.
// ⚠️ Зеркало — DUMP_TTL в ops/mac-local-run/import_dumps.sh:
// очередь резерва отсекает записи старше него (страж test_mac_import_dumps).
const IMPORT_DUMP_TTL = 72 * 3600;
const IMPORT_LOG_TTL = 90 * 24 * 3600;    // история импортов в админке
const IMPORT_HTML_MIN = 1024;             // меньше — заведомо не страница выдачи
const IMPORT_HTML_MAX = 2 * 1024 * 1024;  // 2 МБ: страница выдачи sudrf ≤ ~300 КБ

// Предварительный отбор живой очереди. Точные грейсы и условия повторов
// остаются в import_queue.jq; started тоже показываем в очереди оператора.
// Маленькая metadata позволяет list пропускать завершённые задания без get
// каждого отчёта. Старые записи без metadata читаются обычным способом.
function importQueuePending(record) {
  const localPending = RUNTIME_ENV.LOCAL_JOBS?.queuePending?.(record.uuid);
  if (typeof localPending === "boolean") return localPending;
  const kind = record.kind || "dump";
  if (kind === "writ_waiver" && record.storage_region && record.executor === "vps") {
    return ["queued", "started", "failed"].includes(record.status);
  }
  if (kind !== "dump" && kind !== "case" && !(RUNTIME_ENV.LOCAL_JOBS && kind === "writ_waiver")) return false;
  if (record.status === "failed"
      && String(record.error || "").includes("повтор не поможет — вставьте выдачу заново")) return false;
  if (record.status !== "done") return true;
  return kind === "case" ? (record.fetch_error || 0) > 0
    : (record.fetch_fail || 0) > 0 || (record.card_failed || 0) > 0;
}

function importLogWriteOptions(record) {
  return {
    expirationTtl: IMPORT_LOG_TTL,
    metadata: { queue_pending: importQueuePending(record) },
  };
}

// KV list возвращает страницы: история за 90 дней легко превышает 1000
// ключей. Пустая страница тоже может иметь продолжение.
async function allKvKeys(env, prefix) {
  const keys = [];
  let cursor;
  do {
    const page = await env.PUSH_SUBSCRIPTIONS.list({ prefix, limit: 1000, cursor });
    keys.push(...page.keys);
    if (page.list_complete !== false) break;
    if (!page.cursor || page.cursor === cursor) throw new Error("import log pagination stalled");
    cursor = page.cursor;
  } while (cursor);
  return keys;
}

async function listImportLogKeys(env) {
  return allKvKeys(env, "import:log:");
}

// Флаг «есть новое» для НЕМЕДЛЕННОЙ попытки исполнителя (09.09.2026, решение
// юриста «пробовать сразу, провалы — в окно»): один KV-ключ с отметкой
// последней отправки. VPS каждые 5 минут круглосуточно, ежедневно делает
// GET /import-pending — ОДИН KV get (лимит 100 000/день), а не list — и при
// новой отметке сразу гонит очередь import_dumps.sh; слоты court-import.timer
// 12–20 ежедневно и импорты после парсинга остаются страховкой для провалов
// (fetch_fail/card_failed, сервер не взял). Пишется только в ветке vps —
// один write на отправку, как и запись журнала. TTL — как у тела дампа.
const IMPORT_PENDING_KEY = "import:pending";
const IMPORT_PENDING_TTL = IMPORT_DUMP_TTL;
async function markImportPending(env, kind, uuid, ts) {
  await env.PUSH_SUBSCRIPTIONS.put(IMPORT_PENDING_KEY, JSON.stringify({ at: ts, kind, uuid }), {
    expirationTtl: IMPORT_PENDING_TTL,
  });
  if (env.LOCAL_JOBS) await env.LOCAL_JOBS.enqueueImport(kind, uuid);
}

// Кто исполняет операторские импорты (08.09.2026, решение юриста). "vps" —
// Worker только кладёт дамп/задание в KV и заводит запись журнала со статусом
// "queued"; забирает её VPS по слотам court-import.timer тем же
// import_dumps.sh (ops/mac-local-run/import_queue.jq берёт "queued" сразу,
// без грейсов — живого облачного джоба у такой записи нет). "github" — прежний
// путь: workflow_dispatch import_cases.yml / add_cases.yml, статус
// "dispatched"; он же фолбэк для деплоя без [vars]. Причина смены: раннер
// GitHub — лотерея адресов (проба 16.08.2026: 10 из 10 судов режут), и
// провалы всё равно дочитывал VPS — теперь он делает работу сразу и один.
// Аварийный откат — IMPORT_EXECUTOR = "github" + wrangler deploy: действует
// на НОВЫЕ записи, уже стоящие в "queued" заберёт очередь резерва (VPS/Mac).
// ⚠️ Пометки «лист не нужен» (writ_waiver) флага не знают и всегда идут
// через GitHub: очередь резерва их не берёт никогда — к судам они не ходят.
function importExecutor() {
  if (cfgVar("VPS_DATA_REGION", "")) return "vps";
  return cfgVar("IMPORT_EXECUTOR", "github") === "vps" ? "vps" : "github";
}
// Слоты исполнителя по местному времени территории — зеркало
// ops/vps-run/systemd/court-import.timer (страж в test_mac_import_dumps.py
// сверяет var эталона с таймером). Отсюда оператору обещается «сервер
// обработает в ЧЧ:ММ», а истории импортов — «сервер не забрал»: без слотов
// оба текста врали бы о ближайшем повторе. VPS повторяет ежедневно,
// включая выходные и праздники. Для github/Mac-резерва сохраняем будни.
// Это слоты повторов; новые задания VPS проверяет отдельно каждые 5 минут.
const IMPORT_SLOTS_DEFAULT = "12:00,13:00,14:00,15:00,16:00,17:00,18:00,19:00,20:00";
function importSlotsLocal() {
  return String(cfgVar("IMPORT_SLOTS_LOCAL", IMPORT_SLOTS_DEFAULT)).split(",")
    .map((s) => /^(\d{1,2}):(\d{2})$/.exec(s.trim()))
    .filter(Boolean)
    .map((m) => [Number(m[1]), Number(m[2])]);
}
// {last_slot_at, next_slot_at} — ISO, ближайшие слоты вокруг nowMs.
function importSlotsAt(nowMs) {
  const slots = importSlotsLocal();
  if (!slots.length) return { last_slot_at: null, next_slot_at: null };
  const everyDay = importExecutor() === "vps";
  const offMs = calTzOffsetMin() * 60 * 1000;
  const local = new Date(nowMs + offMs);   // местные часы в UTC-полях Date
  let last = null, next = null;
  for (let i = -7; i <= 7; i++) {
    const day = new Date(Date.UTC(
      local.getUTCFullYear(), local.getUTCMonth(), local.getUTCDate() + i
    ));
    const dow = day.getUTCDay();
    if (!everyDay && (dow === 0 || dow === 6)) continue;
    for (const [h, m] of slots) {
      const fire = Date.UTC(
        day.getUTCFullYear(), day.getUTCMonth(), day.getUTCDate(), h, m
      ) - offMs;
      if (fire <= nowMs) { if (last === null || fire > last) last = fire; }
      else if (next === null || fire < next) next = fire;
    }
  }
  return {
    last_slot_at: last === null ? null : new Date(last).toISOString(),
    next_slot_at: next === null ? null : new Date(next).toISOString(),
  };
}

// С 01.09.2026 ГАС «Правосудие» отдаёт суды на именах с ТОЧКОЙ
// («artemovsky.svd.sudrf.ru»), старую форму с «--» 301-редиректит туда —
// вставка оператора несёт новый хост. Реестр, court_domain и ключи KV
// (import:last:*) держат старую форму — сводим к ней перед сравнением
// (зеркала: canon_sudrf_domain в courts.py, canonSudrfHost в admin_page.js).
function canonSudrfHost(h) {
  const s = String(h || "").trim().toLowerCase();
  const m = /^([a-z0-9-]+)\.([a-z0-9]+)\.sudrf\.ru$/.exec(s);
  return m ? m[1] + "--" + m[2] + ".sudrf.ru" : s;
}

// Sudrf-хосты дампа: абсолютные ссылки карточек (rich-paste абсолютизирует
// href «https://<суд>/modules.php?…name=sud_delo…») + маркер Chrome
// «saved from url=…» из файла «только HTML». Пустой массив = хостов в дампе
// нет (относительные href) — сверять нечего, финальная проверка в импортёре.
function detectDumpSudrfHosts(html) {
  const hosts = new Set();
  const cardRe = /https?:\/\/([a-z0-9][a-z0-9.-]*\.sudrf\.ru)\/modules\.php\?[^"'\s<>]*name=sud_delo/gi;
  let m;
  while ((m = cardRe.exec(html)) !== null) hosts.add(canonSudrfHost(m[1]));
  m = /saved from url=\(\d+\)https?:\/\/([a-z0-9][a-z0-9.-]*\.sudrf\.ru)(?=[/\s])/i.exec(html);
  if (m) hosts.add(canonSudrfHost(m[1]));
  return Array.from(hosts).sort();
}

// На одном домене облсуда живут разные инстанции. Площадка srv_num может
// различаться внутри одного раздела, поэтому ключ свежести — domain:delo_id.
const IMPORT_SECTION_DELO_IDS = {
  first_instance: "1540005", appeal: "5", cassation: "2800001",
};
function importSectionIdentity(record) {
  const domain = canonSudrfHost(record && record.court_domain);
  const section = String((record && record.section) || "");
  const deloId = String((record && record.delo_id) || IMPORT_SECTION_DELO_IDS[section] || "");
  const inferred = Object.keys(IMPORT_SECTION_DELO_IDS)
    .find((key) => IMPORT_SECTION_DELO_IDS[key] === deloId);
  if (!domain || !inferred || (section && section !== inferred)) return null;
  return { section: inferred, delo_id: deloId, section_key: `${domain}:${deloId}` };
}

// Только ссылки КАРТОЧЕК: меню страницы содержит ссылки всех разделов.
// Порядок параметров несущественен; rich-paste сериализует & как &amp;.
function detectDumpCardDeloIds(html) {
  const ids = new Set();
  const hrefRe = /\bhref\s*=\s*(?:"([^"]*)"|'([^']*)'|([^\s>]+))/gi;
  let match;
  while ((match = hrefRe.exec(html)) !== null) {
    const href = (match[1] || match[2] || match[3] || "").replace(/&amp;|&#0*38;|&#x0*26;/gi, "&");
    try {
      const params = new URL(href, "https://dump.invalid/").searchParams;
      if (!/^\d+$/.test(params.get("case_id") || "")) continue;
      for (const id of params.getAll("delo_id")) if (/^\d+$/.test(id)) ids.add(id);
    } catch (_) {}
  }
  return Array.from(ids).sort();
}

// Приём дампа от оператора/владельца: валидация → KV → журнал → dispatch.
async function handleAdminImportDump(request, env) {
  const gate = requireAdminRole(request, env, ["owner", "operator"]);
  if (gate.error) return gate.error;
  const jsonHeaders = { "Content-Type": "application/json; charset=utf-8" };
  let body;
  try {
    body = await request.json();
  } catch (_) {
    return new Response("Bad JSON", { status: 400 });
  }
  if (body && Object.prototype.hasOwnProperty.call(body, "__gateway_upload")) {
    try {
      const loaded = await readGatewayImportBody(body, env);
      body = loaded.body;
      jsonHeaders["X-Import-Gateway-SHA256"] = loaded.sha256;
    } catch (error) {
      if (error.sha256) jsonHeaders["X-Import-Gateway-SHA256"] = error.sha256;
      return new Response(JSON.stringify({ ok: false, error: error.message }), {
        status: error.status || 502, headers: jsonHeaders,
      });
    }
  }
  const courtDomain = canonSudrfHost(String((body && body.court_domain) || ""));
  const operator = String((body && body.operator) || "").trim().slice(0, 60);
  const html = typeof (body && body.html) === "string" ? body.html : "";
  if (!/^[a-z0-9][a-z0-9.-]*\.sudrf\.ru$/.test(courtDomain)) {
    return new Response(
      JSON.stringify({ ok: false, error: "court_domain не похож на домен sudrf.ru" }),
      { status: 400, headers: jsonHeaders }
    );
  }
  if (html.length < IMPORT_HTML_MIN) {
    return new Response(
      JSON.stringify({ ok: false, error: "страница слишком короткая — скопируйте страницу результатов целиком (выделением) или приложите файл «только HTML»" }),
      { status: 400, headers: jsonHeaders }
    );
  }
  if (html.length > IMPORT_HTML_MAX) {
    return new Response(
      JSON.stringify({ ok: false, error: "файл больше 2 МБ — это не страница результатов; сохраните её как «только HTML», без картинок" }),
      { status: 400, headers: jsonHeaders }
    );
  }
  // Дамп чужого суда: хост из ссылок карточек обязан совпадать с выбранным
  // судом (страховка от обхода клиентской проверки; импортёр перепроверит).
  const dumpHosts = detectDumpSudrfHosts(html);
  if (dumpHosts.length && (dumpHosts.length > 1 || dumpHosts[0] !== courtDomain)) {
    return new Response(
      JSON.stringify({
        ok: false,
        error: "в странице ссылки суда " + dumpHosts.join(", ")
          + ", а выбран " + courtDomain + " — проверьте выбор суда",
      }),
      { status: 400, headers: jsonHeaders }
    );
  }
  const requestedSection = String((body && body.section) || "");
  const requestedDeloId = String((body && body.delo_id) || "");
  const selected = importSectionIdentity({
    court_domain: courtDomain, section: requestedSection, delo_id: requestedDeloId,
  });
  const cardDeloIds = detectDumpCardDeloIds(html);
  const detected = cardDeloIds.length === 1
    ? importSectionIdentity({ court_domain: courtDomain, delo_id: cardDeloIds[0] }) : null;
  let sectionError = "";
  if ((requestedSection || requestedDeloId) && !selected) {
    sectionError = "неверный раздел суда — обновите страницу и выберите инстанцию заново";
  } else if (cardDeloIds.length > 1) {
    sectionError = "в дампе смешаны ссылки разных инстанций — загрузите выдачу одного раздела";
  } else if (cardDeloIds.length && !detected) {
    sectionError = "раздел дампа не поддерживается — выберите гражданские дела нужной инстанции";
  } else if (selected && detected && selected.delo_id !== detected.delo_id) {
    sectionError = "дамп относится к другой инстанции — проверьте выбранный раздел суда";
  }
  if (sectionError) {
    return new Response(JSON.stringify({ ok: false, error: sectionError }), {
      status: 400, headers: jsonHeaders,
    });
  }
  // Старые формы присылают только домен: раздел можно доказать самим дампом.
  // Без ссылок не угадываем апелляцию: исполнитель уточнит раздел в отчёте.
  const identity = selected || detected;
  const uuid = crypto.randomUUID();
  const dumpKey = `import:dump:${uuid}`;
  const ts = new Date().toISOString();
  const logKey = `import:log:${ts}|${uuid}`;
  // Исполнитель решает начальный статус: "queued" ждёт слота VPS (диспатча
  // нет), "dispatched" — GitHub-джоб уже дёрнут (см. importExecutor).
  const executor = importExecutor();
  const record = {
    uuid, court_domain: courtDomain, operator, ts,
    ...(identity || {}),
    status: executor === "vps" ? "queued" : "dispatched", executor, updated_at: ts,
  };
  await env.PUSH_SUBSCRIPTIONS.put(dumpKey, html, { expirationTtl: IMPORT_DUMP_TTL });
  await env.PUSH_SUBSCRIPTIONS.put(logKey, JSON.stringify(record), importLogWriteOptions(record));
  if (executor !== "vps") {
    const res = await dispatchWorkflowOnGitHub(env, "import_cases.yml", {
      dump_key: dumpKey, court_domain: courtDomain, operator,
      ...(identity ? { delo_id: identity.delo_id, section: identity.section } : {}),
    });
    if (!res.ok) {
      // Диспатч не прошёл — фиксируем в журнале, оператор увидит «failed»
      // сразу, а не по таймауту поллинга.
      record.status = "failed";
      record.error = `${res.error || "dispatch failed"}${res.detail ? ": " + res.detail : ""}`;
      record.updated_at = new Date().toISOString();
      await env.PUSH_SUBSCRIPTIONS.put(logKey, JSON.stringify(record), importLogWriteOptions(record));
      return new Response(JSON.stringify({ ok: false, key: uuid, error: record.error }), {
        status: 502, headers: jsonHeaders,
      });
    }
  } else {
    await markImportPending(env, "dump", uuid, ts);
  }
  console.log(`import dump принят: ${dumpKey} (${courtDomain}, ${operator || "без имени"}, ${html.length} байт, ${executor})`);
  // executor + immediate + next_slot_at — странице: в режиме vps она поллит
  // журнал редко (60 с) и ждёт немедленную попытку сервера, а слот обещает
  // как повтор при провале.
  return new Response(JSON.stringify({
    ok: true, key: uuid, executor, immediate: executor === "vps",
    next_slot_at: importSlotsAt(Date.now()).next_slot_at,
  }), { headers: jsonHeaders });
}

// Выдача сырого дампа GitHub Action'у (Bearer PUSH_SECRET — он уже есть в
// GH secrets; шаблон /subscriptions).
// Авторизация КАНАЛА ИМПОРТА (выдача дампа + приём отчёта). Кроме
// PUSH_SECRET (им ходит GitHub Action) принимаем OWNER_SECRET: резерв на Mac
// делает ту же работу, когда суды режут адреса раннеров, а PUSH_SECRET на
// машине юриста взять НЕОТКУДА — он write-only и в Cloudflare, и в GitHub
// secrets. Границу доверия это не двигает: владельческим секретом открывается
// вся админка, включая запуск workflow, — он и так сильнее (16.08.2026).
function importChannelAuthOk(request, env) {
  const auth = request.headers.get("Authorization") || "";
  if (env.PUSH_SECRET && auth === `Bearer ${env.PUSH_SECRET}`) return true;
  return !!(env.OWNER_SECRET && auth === `Bearer ${env.OWNER_SECRET}`);
}

async function handleImportDumpGet(request, env) {
  if (!importChannelAuthOk(request, env)) {
    return new Response("Unauthorized", { status: 401 });
  }
  const url = new URL(request.url);
  const key = url.searchParams.get("key") || "";
  if (!/^import:dump:[0-9a-f-]{36}$/.test(key)) {
    return new Response("Bad Request", { status: 400 });
  }
  const html = await env.PUSH_SUBSCRIPTIONS.get(key);
  if (html === null) {
    return new Response("Not Found (дамп истёк — TTL 24 ч — или не существовал)", { status: 404 });
  }
  return new Response(html, {
    headers: { "Content-Type": "text/html; charset=utf-8" },
  });
}

// Флаг «есть новое» для поллера VPS (ops/vps-run/import_poll.sh): один
// KV get, тот же канал авторизации, что у выдачи дампа. Никакого list —
// весь смысл эндпоинта в цене одного get 156 раз в день на территорию.
async function handleImportPendingGet(request, env) {
  if (!importChannelAuthOk(request, env)) {
    return new Response("Unauthorized", { status: 401 });
  }
  let pending = null;
  try { pending = JSON.parse(await env.PUSH_SUBSCRIPTIONS.get(IMPORT_PENDING_KEY)); } catch (_) {}
  const body = pending && pending.at
    ? { at: pending.at, kind: pending.kind || null, uuid: pending.uuid || null }
    : { at: null };
  return new Response(JSON.stringify(body), {
    headers: { "Content-Type": "application/json; charset=utf-8" },
  });
}

// ── Точечное добавление дел (блок «Добавить дела» админки) ──────────────────
// Поток — зеркало импорта дампов: POST /admin/add-case кладёт задание в KV
// (import:case:<uuid>, TTL 24 ч), заводит запись ОБЩЕГО журнала импортов
// (kind:"case") и диспатчит add_cases.yml → Action забирает job-JSON
// GET /add-case-job → scripts/add_cases_targeted.py → POST /import-result.
// Строки пачки едут через KV, а не через inputs workflow: ссылка на карточку
// длиннее лимита 100 символов, и ввод оператора не должен касаться shell.

const ADD_CASE_MAX_ITEMS = 20;      // потолок строк в одной пачке
const ADD_CASE_ITEM_MAX = 300;      // длина одной строки (номер или ссылка)
const ADD_CASE_TOTAL_MAX = 8192;    // суммарный размер пачки
// JS-зеркало _FI_CASE_NUM_RE (textutil.py): буквенный или цифровой префикс,
// опциональный средний сегмент постоянного присутствия (Покачи «2-2-279/2026»).
const ADD_CASE_NUM_RE = /^(?:[А-ЯA-Z]+|\d+)-(?:\d+-)?\d+\/\d{4}$/;

// Клиент шлёт строки как есть; здесь — та же нормализация номера, что в
// classify_input (targeted_add.py): «№», NBSP, скобочный двойник, хвост «~ М-».
function addCaseClassify(raw) {
  const s = String(raw || "").trim();
  if (!s) return "";
  if (s.includes("://") || s.toLowerCase().includes(".sudrf.ru")) {
    return "link";
  }
  let n = s.replace(/\u00a0/g, " ").replace(/^\s*(?:№|N)\s*/i, "");
  n = n.split("~")[0].split("(")[0].replace(/\s+/g, "");
  return ADD_CASE_NUM_RE.test(n) ? "number" : "";
}

// Приём пачки от оператора/владельца: валидация построчно → KV → журнал →
// dispatch. Любая невалидная строка = 400 с её номером — сюрпризов после
// отправки быть не должно (содержательные отказы делает скрипт).
async function handleAdminAddCase(request, env) {
  const gate = requireAdminRole(request, env, ["owner", "operator"]);
  if (gate.error) return gate.error;
  const jsonHeaders = { "Content-Type": "application/json; charset=utf-8" };
  let body;
  try {
    body = await request.json();
  } catch (_) {
    return new Response("Bad JSON", { status: 400 });
  }
  const operator = String((body && body.operator) || "").trim().slice(0, 60);
  const rawItems = Array.isArray(body && body.items) ? body.items : null;
  if (!rawItems || !rawItems.length) {
    return new Response(
      JSON.stringify({ ok: false, error: "нет ни одной строки — введите номер дела или ссылку на карточку" }),
      { status: 400, headers: jsonHeaders }
    );
  }
  if (rawItems.length > ADD_CASE_MAX_ITEMS) {
    return new Response(
      JSON.stringify({ ok: false, error: `не больше ${ADD_CASE_MAX_ITEMS} дел за одну отправку — разбейте на части` }),
      { status: 400, headers: jsonHeaders }
    );
  }
  const items = [];
  let total = 0;
  for (let i = 0; i < rawItems.length; i++) {
    const item = String(rawItems[i] || "").trim();
    if (!item || item.length > ADD_CASE_ITEM_MAX) {
      return new Response(
        JSON.stringify({ ok: false, error: `строка ${i + 1}: пустая или длиннее ${ADD_CASE_ITEM_MAX} символов` }),
        { status: 400, headers: jsonHeaders }
      );
    }
    const kind = addCaseClassify(item);
    if (!kind) {
      return new Response(
        JSON.stringify({ ok: false, error: `строка ${i + 1}: не похоже ни на номер дела, ни на ссылку на карточку sudrf` }),
        { status: 400, headers: jsonHeaders }
      );
    }
    if (kind === "link" && !/case_id=\d+/.test(item.replace(/&amp;/g, "&"))) {
      return new Response(
        JSON.stringify({ ok: false, error: `строка ${i + 1}: в ссылке нет case_id — откройте саму карточку дела, а не страницу поиска` }),
        { status: 400, headers: jsonHeaders }
      );
    }
    total += item.length;
    items.push(item);
  }
  if (total > ADD_CASE_TOTAL_MAX) {
    return new Response(
      JSON.stringify({ ok: false, error: "пачка слишком большая — разбейте на части" }),
      { status: 400, headers: jsonHeaders }
    );
  }
  const courtDomain = canonSudrfHost(String((body && body.court_domain) || ""));
  if (courtDomain && !/^[a-z0-9][a-z0-9.-]*\.sudrf\.ru$/.test(courtDomain)) {
    return new Response(
      JSON.stringify({ ok: false, error: "court_domain не похож на домен sudrf.ru" }),
      { status: 400, headers: jsonHeaders }
    );
  }
  const courtSrv = String((body && body.court_srv_num) || "").trim();
  if (courtSrv && !/^[12]$/.test(courtSrv)) {
    return new Response(
      JSON.stringify({ ok: false, error: "court_srv_num: ожидается 1 или 2" }),
      { status: 400, headers: jsonHeaders }
    );
  }
  const uuid = crypto.randomUUID();
  const jobKey = `import:case:${uuid}`;
  const ts = new Date().toISOString();
  const logKey = `import:log:${ts}|${uuid}`;
  const executor = importExecutor();   // см. handleAdminImportDump
  const record = {
    uuid, kind: "case", items_count: items.length,
    preview: items[0].slice(0, 120),
    court_domain: courtDomain, operator, ts,
    status: executor === "vps" ? "queued" : "dispatched", executor, updated_at: ts,
  };
  const job = {
    kind: "case", items, court_domain: courtDomain,
    court_srv_num: courtSrv, operator, ts,
  };
  await env.PUSH_SUBSCRIPTIONS.put(jobKey, JSON.stringify(job), {
    expirationTtl: IMPORT_DUMP_TTL,
  });
  await env.PUSH_SUBSCRIPTIONS.put(logKey, JSON.stringify(record), importLogWriteOptions(record));
  if (executor !== "vps") {
    const res = await dispatchWorkflowOnGitHub(env, "add_cases.yml", {
      job_key: jobKey, operator,
    });
    if (!res.ok) {
      record.status = "failed";
      record.error = `${res.error || "dispatch failed"}${res.detail ? ": " + res.detail : ""}`;
      record.updated_at = new Date().toISOString();
      await env.PUSH_SUBSCRIPTIONS.put(logKey, JSON.stringify(record), importLogWriteOptions(record));
      return new Response(JSON.stringify({ ok: false, key: uuid, error: record.error }), {
        status: 502, headers: jsonHeaders,
      });
    }
  } else {
    await markImportPending(env, "case", uuid, ts);
  }
  console.log(`add-case принят: ${jobKey} (${items.length} строк, ${operator || "без имени"}, ${executor})`);
  return new Response(JSON.stringify({
    ok: true, key: uuid, executor, immediate: executor === "vps",
    next_slot_at: importSlotsAt(Date.now()).next_slot_at,
  }), { headers: jsonHeaders });
}


// Потолок пачки пометок: первый заход юриста — разбор всех зависших дел
// (на 21.08.2026 их 50 на двух территориях), с запасом.
const WRIT_WAIVER_MAX_ITEMS = 60;
// Коды причин — зеркало WRIT_WAIVE_REASONS (scripts/court_monitor/lifecycle.py)
// и WRIT_WAIVE_LABELS (app.js). Список закрытый: свободного текста нет
// намеренно — first_instance целиком уезжает на ПУБЛИЧНУЮ страницу Pages.
const WRIT_WAIVE_REASONS = new Set(["debt_paid", "not_requested", "other"]);

// POST /admin/writ-waiver — ручное закрытие «исполнительный лист не нужен».
//
// Зачем: иск удовлетворён, решение в силе, а лист не выдают, потому что
// ответчик погасил долг добровольно. Из карточки суда это не видно ВООБЩЕ
// (проверка 16 287 событий обеих территорий: «погаш»/«добровольн» — ноль
// вхождений), знание есть только у юриста. Без пометки дело месяцами висит в
// очереди «Ждут ИЛ» и шлёт напоминания — кейс 2-28/2026 ждал 171 день.
//
// Транспорт тот же, что у точечного добавления: KV-job + workflow_dispatch.
// Строки не касаются shell и не упираются в лимит inputs.
async function handleAdminWritWaiver(request, env) {
  const gate = requireAdminRole(request, env, ["owner", "operator"]);
  if (gate.error) return gate.error;
  const jsonHeaders = { "Content-Type": "application/json; charset=utf-8" };
  let body = null;
  try {
    body = await request.json();
  } catch (e) {
    return new Response(JSON.stringify({ ok: false, error: "тело не JSON" }),
      { status: 400, headers: jsonHeaders });
  }
  const action = String((body && body.action) || "set").trim() === "clear"
    ? "clear" : "set";
  const operator = String((body && body.operator) || "").trim().slice(0, 60);
  const rawItems = Array.isArray(body && body.items) ? body.items : [];
  if (!rawItems.length) {
    return new Response(JSON.stringify({ ok: false, error: "пустая пачка" }),
      { status: 400, headers: jsonHeaders });
  }
  if (rawItems.length > WRIT_WAIVER_MAX_ITEMS) {
    return new Response(
      JSON.stringify({ ok: false, error: `за раз не больше ${WRIT_WAIVER_MAX_ITEMS} дел` }),
      { status: 400, headers: jsonHeaders });
  }
  // Построчная валидация с номером строки: сюрпризов после отправки быть не
  // должно (тот же принцип, что в /admin/add-case).
  const items = [];
  for (let i = 0; i < rawItems.length; i++) {
    const it = rawItems[i] || {};
    const num = String(it.case || it.case_id || "").trim();
    const dom = String(it.court_domain || "").trim().toLowerCase();
    const srv = String(it.court_srv_num || it.srv_num || "").trim();
    const reason = String(it.reason || "").trim();
    if (!num || !ADD_CASE_NUM_RE.test(num.split("(")[0].trim())) {
      return new Response(
        JSON.stringify({ ok: false, error: `строка ${i + 1}: не похоже на номер дела` }),
        { status: 400, headers: jsonHeaders });
    }
    // Домен обязателен: номера дел между судами не уникальны (51 совпадение
    // на Урале, 15 в ХМАО) — без пары пометка ушла бы чужому делу.
    if (!/^[a-z0-9][a-z0-9.-]*\.sudrf\.ru$/.test(dom)) {
      return new Response(
        JSON.stringify({ ok: false, error: `строка ${i + 1}: не указан суд дела` }),
        { status: 400, headers: jsonHeaders });
    }
    if (srv && !/^\d{1,3}$/.test(srv)) {
      return new Response(
        JSON.stringify({ ok: false, error: `строка ${i + 1}: неверная площадка суда` }),
        { status: 400, headers: jsonHeaders });
    }
    if (action === "set" && !WRIT_WAIVE_REASONS.has(reason)) {
      return new Response(
        JSON.stringify({ ok: false, error: `строка ${i + 1}: причина не из списка` }),
        { status: 400, headers: jsonHeaders });
    }
    items.push({ case_id: num, court_domain: dom,
                 court_srv_num: srv || "", reason });
  }
  const uuid = crypto.randomUUID();
  const jobKey = `import:writ:${uuid}`;
  const ts = new Date().toISOString();
  const logKey = `import:log:${ts}|${uuid}`;
  const record = {
    uuid, kind: "writ_waiver", items_count: items.length,
    preview: `${action === "clear" ? "отменить закрытие" : "закрыть"}: ${items[0].case_id}`,
    operator, ts, status: "dispatched", updated_at: ts,
  };
  if (env.LOCAL_JOBS || env.WORKFLOW_DISPATCH) {
    record.status = "queued";
    record.executor = env.LOCAL_JOBS ? "vps" : "github";
  }
  const job = { kind: "writ_waiver", action, items, operator, ts };
  if (env.VPS_DATA_REGION) {
    const repos = { hmao: "dashboard", sverdlovsk_yanao: "dashboard-ural",
      bashkortostan: "dashboard-bashkortostan", tyumen: "dashboard-tyumen" };
    const region = env.VPS_DATA_REGION;
    if (!Object.hasOwn(repos, region) || env.GH_REPO !== "SelivanovAS/" + repos[region]) {
      return new Response(JSON.stringify({ok: false, error: "Неверная территория хранилища"}),
        { status: 409, headers: jsonHeaders });
    }
    Object.assign(job, {storage_region: region, uuid});
    Object.assign(record, {storage_region: region, status: "queued", executor: "vps"});
  }
  await env.PUSH_SUBSCRIPTIONS.put(jobKey, JSON.stringify(job), {
    expirationTtl: IMPORT_DUMP_TTL,
  });
  await env.PUSH_SUBSCRIPTIONS.put(logKey, JSON.stringify(record), importLogWriteOptions(record));
  if (record.storage_region) {
    await markImportPending(env, "writ_waiver", uuid, ts);
    return new Response(JSON.stringify({ok: true, key: uuid, executor: "vps"}), {headers: jsonHeaders});
  }
  const res = await dispatchWorkflowOnGitHub(env, "mark_writ.yml", {
    job_key: jobKey, operator,
  });
  if (!res.ok) {
    record.status = "failed";
    record.error = `${res.error || "dispatch failed"}${res.detail ? ": " + res.detail : ""}`;
    record.updated_at = new Date().toISOString();
    await env.PUSH_SUBSCRIPTIONS.put(logKey, JSON.stringify(record), importLogWriteOptions(record));
    return new Response(JSON.stringify({ ok: false, key: uuid, error: record.error }), {
      status: 502, headers: jsonHeaders,
    });
  }
  console.log(`writ-waiver принят: ${jobKey} (${items.length} дел, ${action}, ${operator || "без имени"})`);
  return new Response(JSON.stringify({ ok: true, key: uuid }), { headers: jsonHeaders });
}

// Выдача job-файла GitHub Action'у (Bearer PUSH_SECRET — шаблон /import-dump).
async function handleAddCaseJobGet(request, env) {
  // Тот же канальный гейт, что у выдачи дампов (importChannelAuthOk): кроме
  // PUSH_SECRET принимаем владельческий. Иначе резерв на Mac пачку не
  // заберёт — PUSH_SECRET на машине юриста взять НЕОТКУДА (write-only и в
  // Cloudflare, и в GitHub secrets). Границу доверия это не двигает:
  // владельческим секретом и так открыта вся админка, включая запуск
  // workflow. 16.08.2026 эту правку сделали /import-dump, а этот роут забыли
  // — из-за чего локальная дочитка пачек не работала вовсе (23.08.2026).
  if (!importChannelAuthOk(request, env)) {
    return new Response("Unauthorized", { status: 401 });
  }
  const url = new URL(request.url);
  const key = url.searchParams.get("key") || "";
  // Канал выдачи job'ов общий у двух пультовых операций: точечное добавление
  // дел (import:case:) и пометка «лист не нужен» (import:writ:). Роут не
  // переименовываем — на него завязаны add_cases.yml и его страж.
  if (!/^import:(?:case|writ):[0-9a-f-]{36}$/.test(key)) {
    return new Response("Bad Request", { status: 400 });
  }
  const job = await env.PUSH_SUBSCRIPTIONS.get(key);
  if (job === null) {
    return new Response("Not Found (задание истекло — TTL 24 ч — или не существовало)", { status: 404 });
  }
  return new Response(job, {
    headers: { "Content-Type": "application/json; charset=utf-8" },
  });
}

// Счётчики последней попытки остаются на верхнем уровне: их читает очередь.
// Накопительные действия храним отдельно от остатка ошибок и повторного отсева.
const IMPORT_RESULT_COUNTERS = ["added", "promoted", "already", "skipped_role", "no_link", "subsidiary", "rows",
                     // Иск к производству не принят (возврат / отказ в принятии /
                     // передача по подсудности) — в картотеку не заводим с
                     // 14.08.2026; без ключа корзина молча пропала бы из сводки.
                     "not_accepted",
                     // Карточка дела основной картотеки (16.08.2026): суд отдал
                     // блок-страницу вместо карточек, дела завелись пустышками,
                     // а сводка написала «+4 в картотеку» — провал был виден
                     // только в свёртке «Отчёт построчно».
                     "card_failed", "refilled",
                     // Давно решённые дела против банка (18.08.2026): заведены
                     // тихо сразу в архивное окно, в added не входят — без
                     // ключа корзина молча пропала бы из сводки.
                     "resolved_old",
                     // Трек «Иски банка» в дамповом импорте: заведения считались
                     // всегда, а отказы терялись здесь — оператор видел «+1
                     // добавлено» там, где в трек ушло ещё четыре дела (разбор
                     // 14.08.2026). Список обязан совпадать с jq-пейлоадом в
                     // import_cases.yml — что не перечислено там, сюда не доедет.
                     "excluded_result", "excluded_writ", "already_spent",
                     "seen_cached", "bank_capped", "fetch_fail",
                     // ветка апелляции (дамп капчёвого апел-суда, 25.08.2026):
                     // дела, приклеенные к известной 1-й инстанции.
                     "linked",
                     // ветка президиума (кассация по делам мировых судей,
                     // 04.09.2026): дела до реформы ГПК, пропущенные без карточки.
                     "skipped_old", "skipped_region", "needs_review",
                     // счётчики точечного добавления (kind:"case").
                     // ⚠️ fetch_error — не косметика: по нему очередь резерва
                     // (ops/mac-local-run/import_queue.jq) узнаёт пачку,
                     // которую надо переделать. Без ключа пачка с потерянной
                     // строкой выглядела бы успешной (23.08.2026).
                     "items", "added_main", "added_bank", "reactivated", "refused", "not_found",
                     "fetch_error",
                     // счётчики пометки «лист не нужен» (kind:"writ_waiver")
                     "waived", "updated", "cleared"];
const IMPORT_TOTAL_COUNTERS = ["added", "added_bank", "added_main", "resolved_old",
  "linked", "promoted", "reactivated", "refilled"];
function importAttemptSnapshot(record, id, startedAt) {
  const counts = {};
  for (const key of IMPORT_RESULT_COUNTERS) counts[key] = record[key] || 0;
  return { id, started_at: startedAt, finished_at: record.updated_at,
    status: record.status, source: record.source || "", counts,
    lines: (record.lines || []).slice(0, 100), error: record.error || "",
    card_fail_reason: record.card_fail_reason || "", run_url: record.run_url || "" };
}
function importAttemptApply(previous, current, body, now) {
  const id = String(body.attempt_id || "");
  if (!id || (previous.kind && previous.kind !== "case" && previous.kind !== "dump")) return current;
  const attempts = (previous.attempts || []).map(a => ({...a}));
  // Старый отчёт — известный минимум, а не выдуманная история всех повторов.
  if (!attempts.length && ["done", "failed"].includes(previous.status)) {
    attempts.push(importAttemptSnapshot(previous, "legacy:" + previous.updated_at,
      previous.updated_at || previous.ts));
    current.attempt_history_incomplete = true;
  }
  const index = attempts.findIndex(a => a.id === id);
  const old = index >= 0 ? attempts[index] : null;
  let startedAt = old ? old.started_at : body.attempt_started_at;
  if (!Number.isFinite(Date.parse(startedAt))) startedAt = now;
  startedAt = new Date(startedAt).toISOString();
  const attempt = importAttemptSnapshot(current, id, startedAt);
  if (body.status === "started") {
    attempt.counts = {}; attempt.lines = []; attempt.error = "";
    attempt.card_fail_reason = ""; delete attempt.finished_at;
  }
  if (index >= 0) attempts[index] = attempt; else attempts.push(attempt);
  attempts.sort((a, b) => String(a.started_at).localeCompare(String(b.started_at))
    || a.id.localeCompare(b.id));
  current.attempts = attempts;
  current.attempt_count = attempts.length;
  current.totals = Object.fromEntries(IMPORT_TOTAL_COUNTERS.map(k => [k, 0]));
  for (const a of attempts) {
    if (a.status !== "done") continue; // неопубликованный результат не выдаём за приём
    for (const key of IMPORT_TOTAL_COUNTERS) current.totals[key] += a.counts[key] || 0;
  }
  const latest = attempts[attempts.length - 1];
  current.attempt_id = latest.id;
  current.status = latest.status;
  current.updated_at = latest.finished_at || latest.started_at;
  // Запоздалый отчёт старой попытки дополняет историю, но не возвращает сбой
  // и не стирает остаток недочитанного у более поздней попытки.
  if (latest.id !== id) {
    for (const key of IMPORT_RESULT_COUNTERS) current[key] = previous[key] || 0;
    for (const key of ["lines", "error", "card_fail_reason", "source", "run_url"]) {
      if (previous[key] !== undefined) current[key] = previous[key]; else delete current[key];
    }
  }
  return current;
}

// Восстановление старого отчёта по проверенным журналам исполнителя.
// Условие версии исключает перезапись попытки, завершившейся после сверки.
async function restoreImportAttemptHistory(env, key, record, body) {
  const attempts = body.restore_attempts;
  if (record.updated_at !== body.expected_updated_at || record.attempts?.length
      || record.status !== "done" || !["dump", "case"].includes(record.kind || "dump")) return new Response("Report changed", {status:409});
  if (!Array.isArray(attempts) || !attempts.length || attempts.length > 100) {
    return new Response("Bad history", {status:400});
  }
  const ids = new Set();
  let lastTime = -Infinity;
  for (const a of attempts) {
    const start = Date.parse(a.started_at), end = Date.parse(a.finished_at);
    if (!/^recovered-[a-zA-Z0-9-]{1,100}$/.test(a.id || "") || ids.has(a.id)
        || !Number.isFinite(start) || !Number.isFinite(end) || start < lastTime || end < start
        || end > Date.parse(record.updated_at)
        || a.status !== "done" || !a.counts || typeof a.counts !== "object"
        || !Array.isArray(a.lines) || a.lines.length > 100
        || a.lines.some(line => typeof line !== "string" || line.length > 10000)
        || Object.entries(a.counts).some(([k,v]) => !IMPORT_RESULT_COUNTERS.includes(k)
          || !Number.isSafeInteger(v) || v < 0)) return new Response("Bad history", {status:400});
    ids.add(a.id); lastTime = start;
  }
  const latest = attempts[attempts.length - 1];
  if (latest.finished_at !== record.updated_at
      || IMPORT_RESULT_COUNTERS.some(k => (latest.counts[k] || 0) !== (record[k] || 0))) {
    return new Response("Latest result differs", {status:409});
  }
  record.attempts = attempts.map(a => importAttemptSnapshot({...a.counts, ...a,
    updated_at:a.finished_at, source:"vps"}, a.id, new Date(a.started_at).toISOString()));
  record.attempt_id = latest.id;
  record.attempt_count = attempts.length;
  record.totals = Object.fromEntries(IMPORT_TOTAL_COUNTERS.map(k => [k,
    attempts.reduce((sum,a) => sum + (a.counts[k] || 0), 0)]));
  record.attempt_history_recovered = new Date().toISOString();
  delete record.attempt_history_incomplete;
  await env.PUSH_SUBSCRIPTIONS.put(key, JSON.stringify(record), importLogWriteOptions(record));
  // Свежесть чужой, более новой загрузки того же суда не переписываем.
  const identity = importSectionIdentity(record);
  for (const freshKey of new Set(["import:last:" + record.court_domain,
      ...(identity ? ["import:last:" + identity.section_key] : [])])) {
    const raw = await env.PUSH_SUBSCRIPTIONS.get(freshKey);
    if (!raw) continue;
    const fresh = JSON.parse(raw);
    if (fresh.ts !== record.updated_at) continue;
    for (const k of ["added", "added_bank", "promoted"]) fresh[k] = record.totals[k];
    await env.PUSH_SUBSCRIPTIONS.put(freshKey, JSON.stringify(fresh));
  }
  return Response.json({ok:true, restored:attempts.length, totals:record.totals});
}

// Итог импорта от Action'а: started/done/failed + числа + строки отчёта.
// Обновляет запись журнала по uuid из dump_key (импорт дампов) либо job_key
// (точечное добавление, kind:"case") — журнал у обоих каналов общий.
async function handleImportResult(request, env) {
  if (!importChannelAuthOk(request, env)) {
    return new Response("Unauthorized", { status: 401 });
  }
  let body;
  try {
    body = await request.json();
  } catch (_) {
    return new Response("Bad JSON", { status: 400 });
  }
  const m = /^import:dump:([0-9a-f-]{36})$/.exec(String(body.dump_key || ""))
    || /^import:(?:case|writ):([0-9a-f-]{36})$/.exec(String(body.job_key || ""));
  const status = String(body.status || "");
  if (!m || !["started", "done", "failed"].includes(status)) {
    return new Response("Bad Request", { status: 400 });
  }
  if (body.attempt_id && !/^[a-zA-Z0-9:._-]{1,120}$/.test(String(body.attempt_id))) {
    return new Response("Bad attempt id", { status: 400 });
  }
  const uuid = m[1];
  // Отчёт старого задания тоже должен находиться за первой страницей KV.
  const logKeys = await listImportLogKeys(env);
  const entry = logKeys.find((k) => k.name.endsWith(`|${uuid}`));
  if (!entry) {
    return new Response(JSON.stringify({ ok: false, error: "запись журнала не найдена" }), {
      status: 404, headers: { "Content-Type": "application/json; charset=utf-8" },
    });
  }
  let record = {};
  try { record = JSON.parse(await env.PUSH_SUBSCRIPTIONS.get(entry.name)) || {}; } catch (_) {}
  if (body.restore_attempts !== undefined) {
    return restoreImportAttemptHistory(env, entry.name, record, body);
  }
  const previous = JSON.parse(JSON.stringify(record));
  const existingAttempt = (record.attempts || []).find(a => a.id === body.attempt_id);
  // Повтор HTTP-отчёта и запоздалый started не меняют счётчики/свежесть.
  if (existingAttempt && (existingAttempt.status === "done"
      || existingAttempt.status === "failed" && status === "started")) {
    return Response.json({ok: true, duplicate: true});
  }
  const isDump = (record.kind || "dump") === "dump";
  if (isDump) {
    const selected = importSectionIdentity(record);
    const reported = importSectionIdentity({
      court_domain: record.court_domain, section: body.section, delo_id: body.delo_id,
    });
    // Исполнитель не должен незаметно переименовать выбранную инстанцию.
    // Ошибочный отчёт оставляет журнал и свежесть нетронутыми. У failed
    // сохраняем выбор: диагностический отчёт мог появиться до разбора HTML.
    if (status === "done" && ((body.section || body.delo_id) && !reported
        || selected && reported && selected.section_key !== reported.section_key)) {
      return new Response(JSON.stringify({ ok: false, error: "раздел отчёта не совпадает с заданием" }), {
        status: 409, headers: { "Content-Type": "application/json; charset=utf-8" },
      });
    }
    let identity = selected || reported;
    if (!identity && status === "done" && body.dump_key) {
      // Старые задания/исполнители могут не передать section. Пока тело
      // живо, восстанавливаем раздел по карточкам, не по одному домену.
      const ids = detectDumpCardDeloIds(await env.PUSH_SUBSCRIPTIONS.get(body.dump_key) || "");
      if (ids.length === 1) identity = importSectionIdentity({
        court_domain: record.court_domain, delo_id: ids[0],
      });
    }
    if (identity) Object.assign(record, identity);
  }
  if (body.attempt_id) {
    delete record.error;
    if (status !== "started") {
      delete record.lines;
      delete record.card_fail_reason;
      delete record.run_url;
    }
  }
  record.status = status;
  record.updated_at = new Date().toISOString();
  for (const num of IMPORT_RESULT_COUNTERS) {
    if (typeof body[num] === "number" && Number.isFinite(body[num]) && body[num] >= 0) {
      record[num] = Math.trunc(body[num]);
    } else if (body.attempt_id && status !== "started") record[num] = 0;
  }
  if (Array.isArray(body.lines)) {
    record.lines = body.lines.map(String).slice(0, 100);
  }
  if (typeof body.run_url === "string" && /^https:\/\//.test(body.run_url)) {
    record.run_url = body.run_url.slice(0, 300);
  }
  if (typeof body.error === "string" && body.error) {
    record.error = body.error.slice(0, 500);
  }
  // Почему суд не отдал карточки (403 / страница защиты / проверочный код /
  // заглушка) — строка, а не счётчик: точная причина уже есть построчно, а
  // сводке нужен один вывод. Числовой whitelist выше строки режет.
  // Пустая причина ЧИСТИТ прежнюю: re-run того же job после снятия блока
  // перезаписывает счётчики (card_failed=0), и оставшаяся строка «HTTP 403…»
  // красила бы успешный прогон предупреждением (ревью Fable 16.08.2026).
  if (typeof body.card_fail_reason === "string" && body.card_fail_reason) {
    record.card_fail_reason = body.card_fail_reason.slice(0, 200);
  } else if (typeof body.card_fail_reason === "string") {
    delete record.card_fail_reason;
  }
  // Кто отработал запись — облако, VPS (основной исполнитель с 08.09.2026)
  // или резерв на Mac (23.08.2026). Сводка обещает оператору «обработает
  // сервер», и обещание должно быть проверяемым: без маркера видно только,
  // что счётчики поменялись, а кем — нет. ⚠️ БЕЛЫЙ СПИСОК значений, а не
  // slice: поле идёт в рендер админки, и произвольная строка из тела запроса
  // там не нужна.
  if (body.source === "github" || body.source === "mac" || body.source === "vps") {
    record.source = body.source;
  }
  // Раздел, распознанный импортёром по дампу (04.09.2026): на домене облсуда
  // живут апелляция и президиум, и подпись потерь/имени суда в админке по
  // домену была бы ложной. Белый список значений — поле идёт в рендер.
  if (!isDump && ["first_instance", "appeal", "cassation"].includes(body.section)) {
    record.section = body.section;
  }
  if (["court", "presidium"].includes(body.cassation_kind)) {
    record.cassation_kind = body.cassation_kind;
  }
  record = importAttemptApply(previous, record, body, record.updated_at);
  await env.PUSH_SUBSCRIPTIONS.put(entry.name, JSON.stringify(record), importLogWriteOptions(record));
  // Свежесть по инстанции: последний УСПЕШНЫЙ импорт domain:delo_id.
  // Старый доменный ключ без доказанного раздела сохраняется только как
  // legacy; интерфейс не относит его к обеим инстанциям областного суда.
  // Отдельный вечный ключ (без TTL): журнал живёт 90 дней и отдаётся
  // последними 50 записями — при ~52 судах с еженедельным регламентом
  // окна журнала на «когда суд импортировался в последний раз» не хватает.
  // Точечное добавление (kind:"case") светофор НЕ бумпает: свежесть — это
  // регламент полного импорта дампа выдачи, одно дело его не подтверждает.
  // ⚠️ Импорт, у которого суд не отдал карточки, свежесть тоже НЕ подтверждает
  // (16.08.2026): дамп Верх-Исетского завёл НОЛЬ — 12 исков банка отвалились
  // по блок-странице ГАС, — а суд покрасился зелёным «импортирован сегодня».
  // Через неделю оператор к нему не вернулся бы, и дела остались бы
  // ненайденными. Работа сделана, только когда карточки читались.
  const cardsUnread = (record.fetch_fail || 0) + (record.card_failed || 0);
  // ⚠️ Свежесть подтверждают только ДАМПЫ. Пультовые операции (точечное
  // добавление, пометка «лист не нужен») идут по своим делам и суд целиком не
  // обходят — список явный, чтобы следующий kind не бумпнул светофор молча.
  if (record.status === "done" && (!body.attempt_id || record.attempt_id === body.attempt_id)
      && record.court_domain && isDump && cardsUnread === 0
      && !(record.needs_review || 0)) {
    const identity = importSectionIdentity(record);
    await env.PUSH_SUBSCRIPTIONS.put(
      `import:last:${identity ? identity.section_key : record.court_domain}`,
      JSON.stringify({
        court_domain: record.court_domain,
        ...(identity || {}),
        ts: record.updated_at,
        operator: record.operator || "",
        added: (record.totals || record).added || 0,
        // Заведения в трек «Иски банка» — тоже результат импорта: без них
        // светофор писал «+0 из 24» на странице, с которой ушло четыре иска.
        added_bank: (record.totals || record).added_bank || 0,
        promoted: (record.totals || record).promoted || 0,
        // Сколько сберовских строк было на импортированной странице: светофор
        // показывает «+7 из 24», и оператору видно, полный ли вышел импорт
        // (мало добавили из многих — норма, дела уже в базе; мало из малого —
        // повод проверить, ту ли страницу скопировали).
        rows: record.rows || 0,
      })
    );
  }
  return new Response(JSON.stringify({ ok: true }), {
    headers: { "Content-Type": "application/json; charset=utf-8" },
  });
}

// История остаётся компактной, а include_queue=1 добавляет полную живую
// очередь за TTL, по порядку поступления. tracked=uuid,... возвращает итог
// своих отправок даже после их выхода из последних 50 записей истории.
async function handleAdminImportLog(request, env) {
  const gate = requireAdminRole(request, env, ["owner", "operator"]);
  if (gate.error) return gate.error;
  try {
    // ?logonly=1 — горячий поллинг ожидания импорта: клиенту нужен только
    // журнал (найти свою запись по uuid). Пропускаем блок import:last:* —
    // это второй KV-list + get по всем доменам, а lists-лимит free-tier
    // всего 1000/день (инцидент 17.07.2026: отладка импорта сожгла 50%).
    const params = new URL(request.url).searchParams;
    // Исполнителю нужна только полная очередь. История с подробными
    // результатами пачек может занимать сотни КБ даже при пустой очереди.
    const queueOnly = params.get("queue_only") === "1";
    const logOnly = queueOnly || params.get("logonly") === "1";
    const includeQueue = queueOnly || params.get("include_queue") === "1";
    const trackedIds = new Set(String(params.get("tracked") || "").split(",")
      .filter((id) => /^[0-9a-f-]{36}$/.test(id)));
    const keys = (await listImportLogKeys(env)).sort((a, b) => a.name.localeCompare(b.name));
    const historyKeys = queueOnly ? [] : keys.slice(-50).reverse();
    const cutoff = Date.now() - IMPORT_DUMP_TTL * 1000;
    const queueKeys = includeQueue ? keys.filter((k) => {
      const born = Date.parse(k.name.slice("import:log:".length).split("|")[0]);
      return born > cutoff && (!k.metadata || k.metadata.queue_pending !== false);
    }) : [];
    const trackedKeys = keys.filter((k) => trackedIds.has(k.name.split("|").pop()));
    const wanted = new Set([...historyKeys, ...queueKeys, ...trackedKeys].map((k) => k.name));
    const records = new Map();
    await Promise.all([...wanted].map(async (name) => {
      const raw = await env.PUSH_SUBSCRIPTIONS.get(name);
      if (raw === null) return;
      const record = JSON.parse(raw);
      if (record && typeof record === "object") records.set(name, record);
    }));
    const items = historyKeys.map((k) => records.get(k.name)).filter(Boolean);
    const queue = queueKeys.map((k) => records.get(k.name)).filter((record) =>
      record && Date.parse(record.ts) > cutoff && importQueuePending(record)
    ).map((record) => ({ ...record, queue_pending: true }));
    const tracked = trackedKeys.map((k) => records.get(k.name)).filter(Boolean);
    const last = {}, lastSections = {};
    function rememberSection(e) {
      const identity = importSectionIdentity(e);
      if (!identity || !Number.isFinite(Date.parse(e.ts))) return;
      const previous = lastSections[identity.section_key];
      if (!previous || Date.parse(e.ts) > Date.parse(previous.ts)) {
        lastSections[identity.section_key] = { ...e, ...identity };
      }
    }
    if (!logOnly) {
      const lastList = { keys: await allKvKeys(env, "import:last:") };
      (await Promise.all(lastList.keys.map(async (k) => {
        try { return { key: k.name, entry: JSON.parse(await env.PUSH_SUBSCRIPTIONS.get(k.name)) }; }
        catch (_) { return null; }
      }))).filter((e) => e && e.entry).forEach(({ key, entry: e }) => {
        if (e.court_domain && key === `import:last:${e.court_domain}`) last[e.court_domain] = e;
        rememberSection(e);
      });
      // У прежних last:<domain> раздел не сохранялся, а в журнале он есть.
      // Восстанавливаем доказанную свежесть из уже прочитанных записей без
      // дополнительных KV-чтений; неизвестную инстанцию не угадываем.
      for (const record of records.values()) {
        if ((record.kind || "dump") !== "dump" || record.status !== "done"
            || (record.fetch_fail || 0) + (record.card_failed || 0) + (record.needs_review || 0) !== 0) continue;
        rememberSection({ ...record, ts: record.updated_at || record.ts });
      }
    }
    // executor + слоты — истории импортов: запись «queued», пережившая
    // последний слот, помечается «сервер не забрал» (без слотов пометка врала
    // бы в выходные и утром до первого слота).
    return new Response(JSON.stringify({
      items, last, last_sections: lastSections,
      executor: importExecutor(), slots: importSlotsAt(Date.now()),
      ...(includeQueue ? { queue } : {}),
      ...(trackedIds.size ? { tracked } : {}),
    }), {
      headers: { "Content-Type": "application/json; charset=utf-8" },
    });
  } catch (e) {
    console.error("admin/import-log error:", e);
    return new Response("Error", { status: 500 });
  }
}

// Статистика посещений для админки. Читает всю историю ОДНИМ list по префиксу:
// metadata приходит вместе с ключами, поэтому get не нужен ни разу (lists-лимит
// free-tier — 1000/день, инцидент 17.07.2026). Агрегируем здесь, а не на
// странице: admin_page.js — один template literal, где сложный JS писать
// неудобно и легко ошибиться (там нельзя ни backtick, ни ${).
const VISIT_LIST_PAGES_MAX = 5; // страховка от бесконечного курсора
async function handleAdminVisits(request, env) {
  // Оператору не отдаём: посещаемость дашборда — не его работа, а лишний
  // list стоит денег общего бюджета аккаунта.
  const gate = requireAdminRole(request, env, ["owner"]);
  if (gate.error) return gate.error;
  try {
    const rows = [];
    let cursor = undefined;
    for (let page = 0; page < VISIT_LIST_PAGES_MAX; page++) {
      const res = await env.PUSH_SUBSCRIPTIONS.list({
        prefix: "visit:d:", limit: 1000, cursor,
      });
      for (const k of res.keys) {
        // "visit:d:<день>:<vid>" — в vid бывают дефисы, в дне их ровно два,
        // поэтому день выкусываем жёстким шаблоном, а остаток целиком — vid.
        const m = /^visit:d:(\d{4}-\d{2}-\d{2}):(.+)$/.exec(k.name);
        if (!m) continue;
        const md = k.metadata || {};
        rows.push({ d: m[1], v: m[2], os: md.os || "другое", own: md.own === 1 });
      }
      if (res.list_complete) break;
      cursor = res.cursor;
    }
    // Устройство → в какие дни заходило. Строки уникальны по паре (день, vid),
    // поэтому число строк устройства = число его дней.
    const byDevice = new Map();
    for (const r of rows) {
      let e = byDevice.get(r.v);
      if (!e) { e = { days: 0, os: r.os, own: false, first: r.d, last: r.d }; byDevice.set(r.v, e); }
      e.days++;
      if (r.own) e.own = true;
      if (r.d < e.first) e.first = r.d;
      if (r.d >= e.last) { e.last = r.d; e.os = r.os; } // ОС — по свежему заходу
    }
    const byDay = new Map();
    for (const r of rows) {
      let e = byDay.get(r.d);
      if (!e) { e = { d: r.d, u: 0, own: 0, new: 0 }; byDay.set(r.d, e); }
      e.u++;
      if (r.own) e.own++;
      // «Новое» — честно «впервые за окно ретенции», истории глубже неё нет.
      if (byDevice.get(r.v).first === r.d) e.new++;
    }
    const now = Date.now();
    const today = visitDayKey(now);
    const since = (n) => visitDayKey(now - (n - 1) * 86400 * 1000);
    const uniq = (from) => new Set(rows.filter((r) => r.d >= from).map((r) => r.v)).size;
    const from30 = since(30);
    let returning30 = 0, once30 = 0, own30 = 0;
    const os30 = {};
    for (const [v, e] of byDevice) {
      const daysIn30 = rows.filter((r) => r.v === v && r.d >= from30).length;
      if (!daysIn30) continue;
      if (daysIn30 >= 2) returning30++; else once30++;
      if (e.own) own30++;
      os30[e.os] = (os30[e.os] || 0) + 1;
    }
    const devices = Array.from(byDevice.entries()).map(([v, e]) => ({
      // Наружу отдаём только огрызок идентификатора: полный vid из KV не
      // выходит, а шести символов хватает, чтобы отличить строки глазами.
      id: v.replace(/-/g, "").slice(0, 6),
      first: e.first, last: e.last, days: e.days, os: e.os, own: e.own,
    })).sort((a, b) => (a.last === b.last ? b.days - a.days : (a.last < b.last ? 1 : -1)));
    return new Response(JSON.stringify({
      today,
      days: Array.from(byDay.values()).sort((a, b) => (a.d < b.d ? 1 : -1)),
      totals: {
        d1: uniq(today), d7: uniq(since(7)), d30: uniq(from30),
        returning30, once30, own30, os: os30,
      },
      devices,
    }), { headers: { "Content-Type": "application/json; charset=utf-8" } });
  } catch (e) {
    console.error("admin/visits error:", e);
    return new Response("Error", { status: 500 });
  }
}

// ── Экспорт ───────────────────────────────────────────────────────────────────

export default {
  buildAliasMap: wnBuildAliasToCanonical,
  // ── Cron-триггер: запуск GitHub Actions ─────────────────────────────────
  async scheduled(event, env) {
    RUNTIME_ENV = env; // [vars] wrangler.toml → cfgVar()
    // Это обслуживание KV, а не запуск парсера/рассылки. Работает и в
    // выходные; ранний return не даёт запустить второй полный прогон.
    if (event.cron === PROFILE_CLEANUP_CRON) {
      await cleanupProfiles(env);
      return;
    }
    if (env.VPS_DATA_REGION) return;
    if (env.CRON_UTC === "") return; // облачный парсер выключен
    // Текущая дата по МСК (UTC+3)
    const now = new Date(Date.now() + 3 * 3600 * 1000);

    if (isHoliday(now)) {
      console.log(`Пропуск: ${now.toISOString().slice(0, 10)} — праздничный день`);
      return;
    }

    const response = await fetch(
      ghRepoApi() + "/actions/workflows/update_cases.yml/dispatches",
      {
        method: "POST",
        headers: {
          Authorization: `Bearer ${env.GITHUB_PAT}`,
          Accept: "application/vnd.github.v3+json",
          "User-Agent": "CloudflareWorker",
        },
        body: JSON.stringify({
          ref: "main",
          // Cron всегда передаёт smart_skip=true: парсер пропускает нерабочие
          // дни РФ (двойная защита поверх isHoliday() выше) и дела с
          // известной будущей датой (заседание/«без движения») — экономит
          // запросы к ГАС «Правосудие». Ручной workflow_dispatch из UI
          // запускается без этого input и парсит всё как раньше.
          inputs: { smart_skip: "true" },
        }),
      }
    );

    if (response.ok) {
      console.log(`dispatch ok: ${response.status}`);
    } else {
      const body = await response.text();
      const bodyPreview = body.length > 500 ? body.slice(0, 500) + "..." : body;
      console.error(
        `dispatch failed: ${response.status} ${response.statusText} | body: ${bodyPreview}`
      );
    }
  },

  // ── HTTP-обработчик: управление push-подписками ──────────────────────────
  async fetch(request, env) {
    RUNTIME_ENV = env; // [vars] wrangler.toml → cfgVar()
    const url = new URL(request.url);
    const origin = request.headers.get("Origin") || "";

    // Preflight CORS
    if (request.method === "OPTIONS") {
      return new Response(null, { status: 204, headers: corsHeaders(origin) });
    }

    // Счётчик посещений: путь назван нейтрально (/analytics, /track, /collect,
    // /beacon попадают в списки блокировщиков и корпоративных прокси, а
    // операторы связи этому проекту уже резали адреса Worker'а по имени).
    if (url.pathname === "/visit" && request.method === "POST") {
      return handleVisit(request, env);
    }

    if (url.pathname === "/subscribe" && request.method === "POST") {
      return handleSubscribe(request, env);
    }

    if (url.pathname === "/unsubscribe" && request.method === "POST") {
      return handleUnsubscribe(request, env);
    }

    if (url.pathname === "/subscriptions" && request.method === "GET") {
      return handleListSubscriptions(request, env);
    }

    if (url.pathname === "/mark-owner" && request.method === "POST") {
      return handleMarkOwner(request, env);
    }

    if (url.pathname === "/watchlist" && request.method === "POST") {
      return handleSetWatchlist(request, env);
    }

    // Профили синхронизации звёзд (multi-device watchlist)
    if (url.pathname === "/profile/link-code" && request.method === "POST") {
      return handleProfileLinkCode(request, env);
    }

    if (url.pathname === "/profile/link" && request.method === "POST") {
      return handleProfileLink(request, env);
    }

    if (url.pathname === "/profile/get" && request.method === "POST") {
      return handleProfileGet(request, env);
    }

    if (url.pathname === "/profile/watchlist" && request.method === "POST") {
      return handleProfileSetWatchlist(request, env);
    }

    if (url.pathname === "/profile/unlink" && request.method === "POST") {
      return handleProfileUnlink(request, env);
    }

    // Календарный фид (webcal): выдача токена + сам .ics
    if (url.pathname === "/profile/calendar-token" && request.method === "POST") {
      return handleProfileCalendarToken(request, env);
    }

    const calMatch = url.pathname.match(/^\/calendar\/([0-9a-f-]{36})\.ics$/);
    if (calMatch && request.method === "GET") {
      return handleCalendarFeed(request, env, calMatch[1]);
    }

    if (url.pathname === "/admin" && request.method === "GET") {
      return handleAdmin(request, env);
    }

    if (url.pathname === "/admin/push-journal") return handlePushJournal(request, env);

    if (url.pathname === "/admin/data" && request.method === "GET") {
      return handleAdminData(request, env);
    }

    if (url.pathname === "/admin/profile/restore" && request.method === "POST") {
      return handleAdminRestoreProfile(request, env);
    }

    if (url.pathname === "/run-progress" && request.method === "POST") {
      return handleRunProgress(request, env);
    }

    if (url.pathname === "/admin/run-progress" && request.method === "GET") {
      return handleAdminRunProgress(request, env);
    }

    if (url.pathname === "/admin/label" && request.method === "POST") {
      return handleAdminLabel(request, env);
    }

    if (url.pathname === "/admin/unsubscribe" && request.method === "POST") {
      return handleAdminUnsubscribe(request, env);
    }

    if (url.pathname === "/admin/watchlist" && request.method === "POST") {
      return handleAdminWatchlist(request, env);
    }

    if (url.pathname === "/admin/test-push" && request.method === "POST") {
      return handleAdminTestPush(request, env);
    }

    if (url.pathname === "/admin/gh-runs" && request.method === "GET") {
      return handleAdminGhRuns(request, env);
    }

    if (url.pathname === "/admin/dispatch" && request.method === "POST") {
      return handleAdminDispatch(request, env);
    }

    if (url.pathname === "/admin/import-dump" && request.method === "POST") {
      return handleAdminImportDump(request, env);
    }

    if (url.pathname === "/admin/add-case" && request.method === "POST") {
      return handleAdminAddCase(request, env);
    }

    if (url.pathname === "/admin/writ-waiver" && request.method === "POST") {
      return handleAdminWritWaiver(request, env);
    }
    if (url.pathname === "/add-case-job" && request.method === "GET") {
      return handleAddCaseJobGet(request, env);
    }

    if (url.pathname === "/import-dump" && request.method === "GET") {
      return handleImportDumpGet(request, env);
    }
    if (url.pathname === "/import-pending" && request.method === "GET") {
      return handleImportPendingGet(request, env);
    }

    if (url.pathname === "/import-result" && request.method === "POST") {
      return handleImportResult(request, env);
    }

    if (url.pathname === "/admin/visits" && request.method === "GET") {
      return handleAdminVisits(request, env);
    }

    if (url.pathname === "/admin/import-log" && request.method === "GET") {
      return handleAdminImportLog(request, env);
    }

    return new Response("Not Found", { status: 404 });
  },
};
