"""Обновление данных ждёт закрытия карточек и не теряет накопленный хвост."""
from .js_support import functions, run_json


def test_open_overlays_defer_refresh():
    result = run_json(functions("uiBusyForRefresh") + r"""
let activeCaseNumber = '', open = '', beacon = false;
const document = {
  getElementById: id => ({classList: {contains: () => open === id}}),
  body: {classList: {contains: () => beacon}},
};
const states = [uiBusyForRefresh()];
for (const id of ['filters-sheet', 'sync-sheet', 'whatsnew-sheet', 'settings-sheet']) {
  open = id; states.push(uiBusyForRefresh());
}
open = ''; activeCaseNumber = '2-1/2026'; states.push(uiBusyForRefresh());
activeCaseNumber = ''; beacon = true; states.push(uiBusyForRefresh());
beacon = false; states.push(uiBusyForRefresh());
console.log(JSON.stringify(states));
""")
    assert result == [False, True, True, True, True, True, True, False]


def test_refresh_retains_pending_files_and_serializes_passes():
    result = run_json(functions("applyPendingDataRefresh") + r"""
let busy = true, _pendingDataUrls = new Set(['main']), _dataRefreshInFlight = null;
const calls = [], completions = [];
const uiBusyForRefresh = () => busy;
const MAIN_JSON_URL = 'cases.json';
const loadCases = () => { calls.push('main'); return new Promise(r => completions.push(r)); };
const reloadBankDataset = () => { calls.push('bank'); return Promise.resolve(); };
(async () => {
  applyPendingDataRefresh();
  const deferred = calls.length === 0 && _pendingDataUrls.has('main');
  busy = false; applyPendingDataRefresh();
  _pendingDataUrls = new Set(['bank']);
  applyPendingDataRefresh();
  const serialized = calls.join() === 'main' && _pendingDataUrls.has('bank');
  completions.shift()();
  await _dataRefreshInFlight;
  await _dataRefreshInFlight;
  console.log(JSON.stringify({deferred, serialized, calls,
    drained: _pendingDataUrls === null && _dataRefreshInFlight === null}));
})();
""")
    assert result == {"deferred": True, "serialized": True,
                      "calls": ["main", "bank"], "drained": True}


def test_closing_overlays_resumes_refresh():
    result = run_json(functions("closeSettingsSheet", "closeWhatsNew", "closeDrawer") + r"""
let activeCaseNumber = '2-1/2026', _settingsOpenSection = 'sync', resumed = 0;
const document = {getElementById: () => ({classList: {remove() {}}, setAttribute() {}})};
const localStorage = {setItem() {}}, WHATSNEW_KEY = 'seen', WHATSNEW_ID = 'release';
const applyPendingDataRefresh = () => resumed++;
const renderTable = () => {};
closeSettingsSheet(); closeWhatsNew(); closeDrawer();
console.log(JSON.stringify({resumed, activeCaseNumber, section: _settingsOpenSection}));
""")
    assert result == {"resumed": 3, "activeCaseNumber": None, "section": None}


def test_digest_refresh_in_existing_window():
    """Один запрос при возврате и push, ручная проверка не ждёт десять минут."""
    result = run_json(functions("loadLastDigest", "refreshDigestIfDue", "refreshData",
                                "applyLastDigest", "formatDigestDate") + r"""
const navigator = {onLine: true}, AUTO_REFRESH_MIN_MS = 600000, FETCH_TIMEOUT_MS = 100;
const MAIN_JSON_URL = 'cases', loadCases = () => {}, reloadBankDataset = () => {};
const block = {classList:{contains:()=>false}}, meta = {}, body = {dataset:{caseClickBound:'1'}};
const document = {getElementById: id => ({'digest-meta':meta,'digest-body':body,'digest-block':block})[id]};
const window = {location:{href:'https://delosud.ru/hmao/'}}, DIGEST_LAST_SEEN_KEY = 'seen';
const localStorage = {getItem:()=>null}, uiBusyForRefresh = () => false;
const sanitizeDigestHtml = s => s, renderDigestTitle = () => {}, refreshDigestModeVisibility = () => {};
const renders = [], shown = [], filterMineActive = true;
const setDigestView = mode => renders.push([mode, _digestGeneralHtml, _digestTitleDate.full]);
const showDigestBeacon = () => shown.push(meta.textContent);
let digestLoaded = true, currentDigestGeneratedAt = '2026-12-11T08:45:44', _digestRequest = null;
let _digestGeneralHtml, _digestContext, _digestTitleDate, _lastDigestCheckAt = 0, pendingShowBeacon = false;
let requests = 0;
const file = {generated_at:'2026-12-15T08:45:59', html:'Свежий текст', summary:'15 декабря'};
const fetchWithTimeout = async () => { requests++; return {json:async()=>file}; };
(async () => {
  refreshDigestIfDue();
  pendingShowBeacon = true;
  await loadLastDigest();
  refreshDigestIfDue();
  const afterResume = requests;
  refreshData();
  await _digestRequest;
  await applyLastDigest({...file,generated_at:'2026-12-11T08:45:44',summary:'Старый'});
  await applyLastDigest({});
  const afterManual = requests;
  pendingShowBeacon = true;
  await loadLastDigest();
  console.log(JSON.stringify({afterResume, afterManual, renders, shown, summary:meta.textContent}));
})();
""")
    assert result == {"afterResume": 1, "afterManual": 2,
                      "renders": [["mine", "Свежий текст", "15.12.2026"]],
                      "shown": ["15 декабря", "15 декабря"], "summary": "15 декабря"}


def test_late_digest_reaches_open_window_only_after_cache_write():
    """Медленная сеть сначала даёт офлайн-копию, затем сигнал о свежем выпуске."""
    result = run_json(functions("networkFirst", "isLastDigestRequest", "withDeadline",
                                file="service-worker.js") + r"""
const DEADLINE = Symbol(), sent = [], cached = {old:true};
const caches = {open: async()=>({match:async()=>cached})};
let done, stored;
const fetchPublished = () => new Promise(resolve=>{done=resolve;});
const cachePutSafe = async()=>stored;
const notifyDataUpdated = async url=>sent.push(url);
(async () => {
  const fallbacks = [];
  for (const [file,write] of [['data/last_digest.json',true],['data/last_digest.json',false],
                               ['sberbank_dashboard.html',true]]) {
    stored = write;
    let background;
    const event = {waitUntil:p=>{background=p;}};
    const url = 'https://delosud.ru/hmao/'+file;
    fallbacks.push((await networkFirst({url},'cache',event,1)) === cached);
    done({ok:true,clone(){return this;}});
    await background;
  }
  console.log(JSON.stringify({fallbacks, sent}));
})();
""")
    assert result == {"fallbacks": [True, True, True],
                      "sent": ["https://delosud.ru/hmao/data/last_digest.json"]}
