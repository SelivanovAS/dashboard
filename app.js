// ── Неймспейс localStorage территории ───────────────────────────────────────
// Оба фронта (ХМАО /dashboard/ и Урал /dashboard-ural/) живут на одном
// origin github.io, и localStorage у них общий: без префикса звёзды
// watchlist, заметки и owner-секрет перетекали между территориями в одном
// браузерном профиле (на iPhone-PWA хранилища изолированы системой, там
// эффекта не было). STORAGE_NS задаёт region_front.js — файл территории,
// подключённый в HTML раньше app.js: эталон ХМАО NS не задаёт (ключи
// исторические, без префикса — парк не мигрирует), форк задаёт 'ural' →
// ключи вида 'ural:watchlist_v1'. Ключ 'theme' (инлайн в HTML) намеренно
// общий: тема — предпочтение человека, не территории.
const STORAGE_NS=(((typeof window!=='undefined'&&window.REGION_FRONT)||{}).STORAGE_NS)||'';
function lsKey(name){return STORAGE_NS?STORAGE_NS+':'+name:name;}
// Одноразовая миграция старого Урала: значения исторических
// bare-ключей копируются в неймспейс (bare-ключи не удаляем — на общем
// домене это данные ХМАО). Маркер обязателен: пер-ключевая проверка «нет
// ns-ключа → копируй» реанимировала бы осознанно удалённые ключи
// (filter_mine_v1 удаляется при снятии последней звезды). owner_secret не
// копируем — секрет территориален, у соседней территории он всё равно
// получил бы 401 и сбросился.
(function(){
  if(STORAGE_NS!=='ural')return;
  const MARKER=lsKey('ls_migrated_v1');
  try{
    if(localStorage.getItem(MARKER))return;
    ['sber-court-last-visit','sber-court-known-cases',
     'sber-court-read-cases','sber-court-notes','sber-court-sort',
     'watchlist_v1','watchlist_hint_shown','filter_mine_v1',
     'digest_collapsed','digest_last_seen_at','digest_view_v1'
    ].forEach((name)=>{
      const v=localStorage.getItem(name);
      if(v!==null&&localStorage.getItem(lsKey(name))===null)localStorage.setItem(lsKey(name),v);
    });
    localStorage.setItem(MARKER,'1');
  }catch(_){}
})();

// Картотека всегда относится к территории текущей страницы.
const MAIN_JSON_URL='data/cases.json';
const FETCH_TIMEOUT_MS=10000;
// Тяжёлые файлы трека «Иски банка» (список/архив/события — сотни КБ gzip на
// мобильной сети): 10 секунд основного таймаута мало, режем по 30.
const FETCH_TIMEOUT_HEAVY_MS=30000;
// Факт существования cases_bank.json переживает перезагрузку: HEAD-проба
// офлайн падает (SW обрабатывает только GET), и без персиста переключатель
// картотек исчезал бы в офлайне даже при закэшированном датасете.
const BANK_EXISTS_KEY=lsKey('bank_exists_v1');
// Данные подняты из Cache Storage, а не из сети: шапка обязана это показать
// (метка «офлайн» в renderMeta) — иначе снимок недельной давности выглядит
// сегодняшним. Сбрасывается на событии online и при успешной сетевой загрузке.
let _dataFromCache=false;
// Зеркало SCOPE_NS/DATA_CACHE из service-worker.js — формула ДОСЛОВНО та же
// (каталог, из которого открыта страница; фронты ХМАО и Урала живут на одном
// origin, промах по имени увёл бы в чужой кэш). Совпадение стережёт
// test_frontend_offline.py поведенческим тестом.
function dataCacheName(){
  const ns=location.pathname.split('/').slice(0,-1).filter(Boolean).join('-')||'root';
  return 'sber-jurist-'+ns+'-data';
}
// Пагинация рендера: таблица и карточки рисуют первые N строк, дальше —
// «Показать ещё» + IntersectionObserver-дозагрузка. Фильтры/поиск/сортировка
// работают по всему датасету, ограничен только DOM (масштаб трека банка).
const RENDER_CHUNK=120;
const LAST_VISIT_KEY=lsKey('sber-court-last-visit');
const KNOWN_CASES_KEY=lsKey('sber-court-known-cases');
const KNOWN_BANK_CASES_KEY=lsKey('sber-court-known-bank-cases');
const READ_CASES_KEY=lsKey('sber-court-read-cases');
const NOTES_KEY=lsKey('sber-court-notes');
const SORT_PREF_KEY=lsKey('sber-court-sort');
// Свёрнутость «Ближайших заседаний»: #analytics-row пересобирается целиком
// на каждом applyFilters (смена картотеки, фильтр, поиск, сортировка), классы
// свёртки живут в разметке — без персиста блок разворачивался при каждом
// переключении «Основные ⇄ Иски банка». Дефолт (ключа нет) — раскрыто.
const UPCOMING_COLLAPSED_KEY=lsKey('upcoming_collapsed');
function upcomingCollapsed(){try{return localStorage.getItem(UPCOMING_COLLAPSED_KEY)==='true';}catch(_){return false;}}
const ARCHIVE_DAYS=60;
// Запас ПОСЛЕ месячного срока на апел. жалобу (зеркало FI_APPEAL_GRACE_DAYS
// в config.py — держать синхронно). Решение юриста 04.09.2026.
const APPEAL_GRACE_DAYS=14;
// Срок изготовления мотивировки, если суд её не публиковал: 10 РАБОЧИХ дней
// ст. 199 ГПК ≈ 14 календарных (производственного календаря в JS нет —
// приближение всегда в сторону «держать дольше»).
const MOTIVATION_TERM_CAL_DAYS=14;
const MOTIVATED_DECISION_RE=/изготовлено\s+мотивированное\s+решение/i;
// Последний день окна ожидания апел. жалобы по РЕШЁННОМУ делу 1-й инст. —
// зеркало fi_appeal_window_end (lifecycle.py): месяц от мотивировки (событие
// «Изготовлено мотивированное решение» → штамп motivirovka_date трека →
// act_date) + запас; без мотивировки — резолютивка (decision_date →
// hearing_date → event_date) + 14 дн + месяц + запас ≈ прежние 60 дней.
// Месяц — календарный, «то же число следующего месяца» (ст. 108 ГПК; нет
// такого числа → последний день месяца; перенос с нерабочего дня не делаем).
// Повод — 2-857/2026: заседание 25.06, мотивировка 10.08, срок 10.09 — а
// плоские 60 дней от заседания прятали дело с 25.08. null — нет ни одной даты.
function appealWindowEnd(fi){
  if(!fi)return null;
  // Даты — ЛОКАЛЬНАЯ полночь (new Date('YYYY-MM-DD') даёт UTC-полночь и в
  // западных поясах сползает на день назад).
  const local=iso=>{const m=/^(\d{4})-(\d{2})-(\d{2})/.exec(iso||'');return m?new Date(+m[1],+m[2]-1,+m[3]):null;};
  let motiv='';
  (fi.events||[]).forEach(ev=>{if(ev&&ev.date&&MOTIVATED_DECISION_RE.test(ev.text||''))motiv=ev.date;});
  let d=local(parseDate(motiv||fi.motivirovka_date||fi.act_date||''));
  if(!d){
    d=local(parseDate(fi.decision_date||fi.hearing_date||fi.event_date||''));
    if(!d)return null;
    d.setDate(d.getDate()+MOTIVATION_TERM_CAL_DAYS);
  }
  const day=d.getDate();
  d.setDate(1);d.setMonth(d.getMonth()+1);
  const lastOfMonth=new Date(d.getFullYear(),d.getMonth()+1,0).getDate();
  d.setDate(Math.min(day,lastOfMonth));
  d.setDate(d.getDate()+APPEAL_GRACE_DAYS);
  return d;
}
// Архивно ли решённое дело 1-й инст. на сегодня по окну appealWindowEnd.
function fiAppealWindowPassed(fi){
  const end=appealWindowEnd(fi);
  if(!end)return false;
  const today=new Date();today.setHours(0,0,0,0);
  return today>end;
}
const ROLE_MAP={'истец':'plaintiff','ответчик':'defendant','третье лицо':'third_party'};
const ROLE_LABELS={plaintiff:'Истец',defendant:'Ответчик',third_party:'Сбер 3-е лицо'};
// ⚠️ scheduled — «Заседание», а не «Назначено» (решение юриста 14.08.2026).
// Это generic-ветка: тип заседания не опознан, и после фолбэка по last_event
// она осталась ровно у кассационных дел — карточка 7kas публикует ДАТУ
// заседания, но не название события (в cassation.events текст пустой).
// Бейдж стоит в одном ряду с «Беседа»/«Предв-ое СЗ»/«Основное СЗ», то есть
// называет ТИП; «назначено» же описывало состояние, а состояние и так видно
// по дате рядом.
const STATUS_LABELS={active:'В производстве',decided:'Рассмотрено',returned:'Возвращено',scheduled:'Заседание',postponed:'Отложено',suspended:'Без движения',paused:'Приостановлено',awaiting:'Не назначено',prep:'Беседа',prelim:'Предв-ое СЗ',main:'Основное СЗ'};
// Крестик «закрыть» — тот же svg, что стоит в статической разметке
// (маячок дайджеста, шторка фильтров, баннер новых дел, очистка поиска).
// Текстовый «×» из кнопок убран: он сидит на математической оси шрифта и
// всегда стоит выше оптического центра — подробности в .btn-x (styles.css).
const ICON_X='<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round"><line x1="6" y1="6" x2="18" y2="18"/><line x1="6" y1="18" x2="18" y2="6"/></svg>';
function shortCourt(name){
  if(!name)return '';
  return String(name)
    .replace(/\s+городской\s+суд/i,' гор. суд')
    .replace(/\s+районный\s+суд/i,' р-ный суд')
    // «Свердловский областной суд» — апелляция территории Урал.
    .replace(/\s+областной\s+суд/i,' обл. суд')
    .replace(/кассационный\s+суд\s+общей\s+юрисдикции/i,'КСОЮ')
    .replace(/Ханты-Мансийского\s+автономного\s+округа\s*-?\s*Югры/i,'ХМАО-Югры')
    // «Суд Ямало-Ненецкого автономного округа» — вторая апелляция Урала.
    // Правило выше требует «Югры», поэтому ЯНАО оно не задевает.
    .replace(/Ямало-Ненецкого\s+автономного\s+округа/i,'ЯНАО')
    .replace(/автономного\s+округа\s*-?\s*Югры/i,'АО-Югры')
    // Урал: город входит в САМО имя суда — 8 судов ЕКБ, 4 Нижнего Тагила,
    // 2 Каменска-Уральского (regions/sverdlovsk_yanao.py). На мобильной
    // карточке полное имя переносилось в 2-3 строки, в колонке «Суд»
    // (130px) уходило в многоточие. Хвост «Свердловской области» приезжает
    // с карточек апелляции и КСОЮ (длинная форма, см. courts.py) — снимаем
    // вместе с городом. Полное имя остаётся в title и в drawer.
    .replace(/\s+г\.\s*Екатеринбурга(?:\s+Свердловской\s+области)?/i,' ЕКБ')
    .replace(/\s+г\.\s*Нижний\s+Тагил(?:\s+Свердловской\s+области)?/i,' Н. Тагила')
    .replace(/\s+г\.\s*Каменск-Уральского(?:\s+Свердловской\s+области)?/i,' Каменска-Ур.');
}
/* ---------- Фильтр «Суд» ---------- */
// Ключ фильтра — нормализованное ИМЯ суда 1-й инстанции, НЕ court_domain и
// НЕ srv_num. Проверено на данных 19.08.2026: srv_num у одного суда записан
// то числом, то null (Сургутский городской: 7 дел с '1' + 35 с null — ключ
// «домен|srv» раскалывает суд на два пункта), а фолбэк null→1 сливает два
// суда домена vartovray--hmao (районный и Покачи оба живут с null). Имя же
// заполнено всегда (в т.ч. у дел без домена, заведённых с выдачи апелляции)
// и уникально в реестрах — Покачи отличается скобкой «(г. Покачи)».
// Единственный дефект имени — ё/е-расхождение источников («Березовский» и
// «Берёзовский» — реальные две строки одного суда) — снимается нормализацией.
function courtFilterNorm(s){
  return String(s||'').replace(/ё/g,'е').replace(/Ё/g,'Е').replace(/\s+/g,' ').trim().toLowerCase();
}
function courtFilterKey(c){
  // Всегда суд 1-й инстанции, а не текущей стадии: коллеги думают «дела
  // моего суда», и дело не должно «уезжать» из фильтра при апелляции.
  return courtFilterNorm(c&&c.firstInstanceCourt);
}
// Пункты выпадашки по списку дел: [{key,label,short,count}], алфавит по
// короткой подписи. Дела без имени суда пункта не дают. При ё/е-коллизии
// подписью детерминированно становится вариант с «ё» (реестровое написание),
// независимо от порядка дел в датасете.
function courtFilterEntries(list){
  const map=new Map();
  (list||[]).forEach(c=>{
    const key=courtFilterKey(c);
    if(!key)return;
    const name=String(c.firstInstanceCourt||'').replace(/\s+/g,' ').trim();
    const cur=map.get(key);
    if(!cur)map.set(key,{label:name,count:1});
    else{
      cur.count++;
      if(/[ёЁ]/.test(name)&&!/[ёЁ]/.test(cur.label))cur.label=name;
    }
  });
  return [...map.entries()]
    .map(([key,e])=>({key,label:e.label,short:shortCourt(e.label),count:e.count}))
    .sort((a,b)=>a.short.localeCompare(b.short,'ru'));
}
// Получатель исполнительного листа — почти всегда подразделение ФССП с очень
// длинным официальным именем («Отделение судебных приставов по взысканию
// задолженности с юридических лиц по г. Тюмени и Тюменскому району» — 105
// символов из ops/writ_probe/report.txt). На экран идёт сокращённое, полное
// остаётся в title. Кроме приставов встречается «Взыскатель» — его не трогаем.
function shortBailiff(name){
  if(!name)return '';
  return String(name)
    .replace(/Межрайонное\s+отделение\s+судебных\s+приставов/i,'МОСП')
    .replace(/Отделени[ея]\s+судебных\s+приставов/i,'ОСП')
    .replace(/Управлени[ея]\s+Федеральной\s+службы\s+судебных\s+приставов/i,'УФССП')
    .replace(/по\s+взысканию\s+задолженности\s+с\s+юридических\s+лиц/i,'по взысканию задолж. с юрлиц')
    // \b в JS считает словом только ASCII, с кириллицей не срабатывает —
    // границы задаём явно, как в shortCourt (через \s+ и lookahead).
    .replace(/\s+район(ам|у|а|е)(?=[\s,.)]|$)/gi,' р-н$1');
}
// Реквизиты какой инстанции показывать на карточке (суд, судья).
// Не совпадает со стадией: в cassation_watch/cassation_pending апелляция
// уже отработала и дело вернулось в 1-ю инстанцию — там оно физически
// лежит и туда подаётся касс. жалоба (ст. 377 ГПК), её суд юристу и нужен.
// Решение юриста 16.07.2026; прежде эти стадии подписывались облсудом.
function isAppealStage(c){
  return (c&&c.stage)==='appeal';
}
// На стадии cassation фокус карточки уезжает на 7kas (Седьмой КСОЮ):
// номер дела — 8Г-XXX, ссылка — на 7kas.sudrf.ru. На других кассац.
// подстадиях (cassation_watch/pending) карточки на 7kas ещё нет.
function isCassationStage(c){
  return stageGroup(c)==='cassation';
}
// Кассация территории — из блока region в cases.json (ХМАО-фолбэк для
// данных без блока). У Башкирии будет 6-й КСОЮ — фронт не правится.
function regionCassation(){
  return (window.REGION_INFO&&window.REGION_INFO.cassation)||null;
}
// Исходные часы не переводим: у заседания пояс суда, у расписания обхода — территории.
function hearingTimezone(c,stageKey){
  const r=(typeof window!=='undefined'&&window.REGION_INFO)||{};
  const stage=stageKey||(isCassationStage(c)?'cs':c&&c.stage==='appeal'?'ap':'fi');
  const b=(c&&(stage==='cs'?c._cs:stage==='ap'?c._ap:c._fi))||{};
  const courts=stage==='cs'?[...(r.presidium_courts||[]),...(r.cassation?[r.cassation]:[])]:stage==='ap'?(r.appeal_courts||[]):(r.fi_courts||[]);
  const court=courts.find(x=>x.domain===b.court_domain)||(stage==='cs'&&!b.court_domain?r.cassation:null)||{};
  for(const timezone of [b.timezone,court.timezone,r.timezone,'Asia/Yekaterinburg']){
    if(!timezone)continue;
    const valid=hearingTimezone._valid||(hearingTimezone._valid=new Set());
    if(valid.has(timezone))return timezone;
    try{new Intl.DateTimeFormat('en',{timeZone:timezone});valid.add(timezone);return timezone;}catch(_){}
  }
  return 'Asia/Yekaterinburg';
}
function hearingZoneLabel(c,stageKey){
  const timezone=hearingTimezone(c,stageKey);
  const r=(typeof window!=='undefined'&&window.REGION_INFO)||{};
  if(timezone===(r.timezone||'Asia/Yekaterinburg'))return '';
  if(timezone==='Europe/Samara')return 'Самара, UTC+4';
  return 'время суда: '+timezone;
}
function hearingUtcMs(dateIso,time,timezone){
  const m=/^(\d{4})-(\d{2})-(\d{2})$/.exec(dateIso||'');
  if(!m)return NaN;
  const hm=/^(\d{1,2}):(\d{2})$/.exec(time||'');
  const local=Date.UTC(+m[1],+m[2]-1,+m[3],hm?+hm[1]:0,hm?+hm[2]:0);
  const fmt=new Intl.DateTimeFormat('en-GB',{timeZone:timezone,year:'numeric',month:'2-digit',day:'2-digit',hour:'2-digit',minute:'2-digit',second:'2-digit',hourCycle:'h23'});
  let utc=local;
  for(let i=0;i<3;i++){
    const ps=fmt.formatToParts(utc),p=n=>+ps.find(x=>x.type===n).value;
    const delta=local-Date.UTC(p('year'),p('month')-1,p('day'),p('hour'),p('minute'),p('second'));
    utc+=delta;if(!delta)break;
  }
  return utc;
}
// Бейдж региона в шапке: чей это дашборд («ХМАО-Югра», «ЕКБ + ЯНАО»).
// Приоритет: блок region из cases.json → REGION_FRONT.REGION_LABEL (файл
// территории — данные свежего форка ещё пусты) → ХМАО (легаси-данные).
function updateRegionBadge(){
  const el=document.getElementById('header-region');
  if(!el)return;
  const ri=window.REGION_INFO;
  const rf=window.REGION_FRONT||{};
  el.textContent=(ri&&(ri.name_short||ri.name))||rf.REGION_LABEL||'ХМАО-Югра';
  el.title=(ri&&ri.name)||'';
}
function courtLabel(c){
  // Имя касс. суда — из данных дела (cassation.court, снято парсером с
  // карточки 7kas); конфиг региона — средняя ступень, ХМАО — фолбэк.
  if(isCassationStage(c)){
    const ks=regionCassation();
    return shortCourt(c.cassationCourt||(ks&&ks.name)||'Седьмой кассационный суд общей юрисдикции');
  }
  // Имя апел-суда — из данных (appeal.court): в регионе их может быть
  // несколько (Свердловский облсуд + Суд ЯНАО). ХМАО-фолбэк — для записей
  // без поля (до миграции court_domain).
  if(isAppealStage(c))return shortCourt(c.appealCourt||'')||'Суд ХМАО-Югры';
  return shortCourt(c.firstInstanceCourt||'');
}
function courtTitle(c){
  if(isCassationStage(c)){
    const ks=regionCassation();
    return c.cassationCourt||(ks&&ks.name)||'Седьмой кассационный суд общей юрисдикции';
  }
  if(isAppealStage(c))return c.appealCourt||'Суд Ханты-Мансийского автономного округа - Югры';
  return c.firstInstanceCourt||'';
}
// Судья по стадии — парная к courtLabel: имя суда и имя судьи обязаны
// быть из одной инстанции. Без неё под именем апел-суда встал бы судья
// 1-й инстанции (37 из 38 дел стадии appeal имеют оба поля).
function courtJudge(c){
  if(isCassationStage(c))return c.cassationJudge||'';
  if(isAppealStage(c))return c.appellateJudge||'';
  return c.firstInstanceJudge||'';
}
function shortName(s){
  if(!s)return '';
  const W='[а-яёА-ЯЁa-zA-Z]'; // word char including cyrillic
  const Ws=W+'*';
  // МТУ Росимущества — full agency name with region (region contains commas, ends with last "округе")
  s=s.replace(new RegExp('Межрегиональн'+Ws+'\\s+территориальн'+Ws+'\\s+управлен'+Ws+'\\s+Федеральн'+Ws+'\\s+агентств'+Ws+'[\\s\\S]*округе','gi'),'МТУ Росимущества');
  s=s.replace(new RegExp('Межрегиональн'+Ws+'\\s+территориальн'+Ws+'\\s+управлен'+Ws,'gi'),'МТУ');
  // Финансовый уполномоченный по правам потребителей финансовых услуг
  s=s.replace(new RegExp('Финансов'+Ws+'\\s+уполномоченн'+Ws+'\\s+по\\s+правам\\s+потребителей\\s+финансовых\\s+услуг','gi'),'Фин. уполномоченный');
  // "в лице филиала ..." remove subsidiary details up to "vs" or comma+name
  s=s.replace(/\s*в\s+лице\s+[^,]*(?:,\s*(?=[а-яёА-ЯЁ]))?/gi,'');
  // Remove org forms: ПАО, ООО, ОАО, АО, ЗАО, НКО, ИП (with optional quotes).
  // В JS \b работает только с латиницей/цифрами — для кириллицы нужно
  // явное окружение через lookbehind/lookahead, иначе «НКО» сматчивало
  // подстроку «нко» внутри фамилии «Станков» и превращало её в «Став».
  s=s.replace(/(?<=^|\s)(ПАО|ООО|ОАО|АО|ЗАО|НКО|ИП)(?=\s|[«""]|$)\s*[«""]?\s*/gi,'');
  // Clean leftover closing quotes
  s=s.replace(/[»""]\s*/g,' ');
  // город/города -> г.
  s=s.replace(/города?\s+/gi,'г. ');
  // Наследственное имущество -> Насл. имущество (any case)
  s=s.replace(new RegExp('Наследственн'+Ws+'\\s+имуществ'+Ws,'gi'),'Насл. имущество');
  // Администрация -> Адм.
  s=s.replace(/Администрация/gi,'Адм.');
  // Физлицо: "Фамилия Имя Отчество" -> "Фамилия И.О." (mixed case)
  s=s.replace(/([А-ЯЁ][а-яё]+)\s+([А-ЯЁ])[а-яё]+\s+([А-ЯЁ])[а-яё]+/g,'$1 $2.$3.');
  // ALL CAPS names: "ФАМИЛИЯИМЯ ОТЧЕСТВО" or "ФАМИЛИЯ ИМЕНИ ОТЧЕСТВА"
  s=s.replace(/([А-ЯЁ]{2,})\s+([А-ЯЁ])[А-ЯЁ]+\s+([А-ЯЁ])[А-ЯЁ]+/g,(m,f,i,o)=>{
    const fl=f.charAt(0)+f.slice(1).toLowerCase();
    return fl+' '+i+'.'+o+'.';
  });
  // Collapse multiple spaces
  s=s.replace(/\s{2,}/g,' ');
  return s.trim();
}
/* Тип события движения дела: беседа / предв. СЗ / осн. СЗ / null.
 * Используется и для определения ближайшего заседания, и для «с начала»,
 * и для перехода апелляции к правилам 1-й инстанции. */
function classifyEvent(txt){
  const s=(txt||'').toLowerCase().trimStart();
  if(!s)return null;
  // «Беседа. …» — самостоятельный заголовок карточки ГАС наравне с
  // «Подготовка дела (собеседование)»; до 14.08.2026 фронт его не знал вовсе
  // (бэковый classify_hearing_type знал), и такие дела показывались общим
  // «Назначено». Матч с начала строки: слово встречается и в описаниях.
  if(/подготовк\S*\s+дела|собеседован/.test(s)||/^беседа\b/.test(s))return 'prep';
  if(/предварительн\S*\s+судебн\S*\s+заседан/.test(s))return 'prelim';
  if(/судебн\S*\s+заседан/.test(s))return 'main';
  return null;
}
/* Есть ли в истории движения дела реально прошедшее осн. СЗ,
 * отличное от нового назначения. Нужно, чтобы отличить первое заседание
 * (после передачи дела судье) от настоящего переноса.
 * Если в истории было «рассмотрение с начала», цикл считается сброшенным —
 * заседания ДО последнего такого маркера игнорируем. */
function hasHeldPriorMainHearing(events,newHearingIso){
  if(!Array.isArray(events)||!events.length)return false;
  const today=new Date();today.setHours(0,0,0,0);
  const todayIso=today.toISOString().slice(0,10);
  // Находим самую позднюю дату маркера «рассмотрение с начала» — раньше неё
  // прошлые заседания не считаем «настоящими прошедшими».
  let resetIso='';
  for(const e of events){
    if(!/рассмотрени\S*\s+дела\s+начато\s+с\s+начала/i.test(e.text||''))continue;
    const ed=parseDate(e.date||'');
    if(ed&&ed>resetIso)resetIso=ed;
  }
  for(const e of events){
    if(classifyEvent(e.text)!=='main')continue;
    const ed=parseDate(e.date||'');
    if(!ed)continue;
    if(resetIso&&ed<=resetIso)continue;
    if(ed<todayIso&&ed!==newHearingIso)return true;
  }
  return false;
}
function normalizeResult(raw){
  if(!raw)return 'pending';
  const s=raw.toLowerCase().trim();
  if(/отказ(?:ано)?\s+в\s+передаче/i.test(s))return 'no_transfer';
  if(s==='ожидается'||s==='')return 'pending';
  if(/оставлен\S?\s+без\s+изменен/i.test(s))return 'upheld';
  if(/отменен\S?\s+полностью|отменен\S?\s+с\s/i.test(s))return 'reversed';
  if(/отменен\S?\s+в\s+части|изменен/i.test(s))return 'partial';
  if(/снято\s+с\s+рассмотрен/i.test(s))return 'withdrawn';
  if(/прекращен/i.test(s))return 'dismissed';
  if(/возвращен|жалоб\S+.*возвращен/i.test(s))return 'returned';
  // Присоединение к другому делу (ст. 151 ГПК) — не исход по существу:
  // дело продолжается под номером приёмника. Зеркало _FI_MERGED_RX
  // (scripts/court_monitor/lifecycle.py).
  if(/присоединен\S*\s+к\s+другому\s+делу|(?:объединен|соединен)\S*\s+в\s+одно\s+производств/i.test(s))return 'merged';
  if(/без\s+рассмотрени/i.test(s))return 'unconsidered';
  // Передача по подсудности/подведомственности (ст. 33 ГПК) — не исход по
  // существу: дело продолжится в другом суде под новым номером. Карточка
  // пишет «Передано по подсудности, подведомственности» (25 дел двух
  // территорий 03.09.2026), колонка события — «Дело передано на рассмотрение
  // другого суда». До 03.09.2026 ключа не было: результат читался 'pending',
  // пилюля исхода не рисовалась, а drawer терял строку решения.
  if(/передан\S*\s+(?:по\s+подсудност|по\s+подведомств|на\s+рассмотрение\s+другого\s+суда)/i.test(s))return 'transferred';
  // «отказано» проверяем ДО «удовлетворен»: «ОТКАЗАНО в удовлетворении иска»
  // иначе матчится по подстроке «удовлетворении» → 'reversed' и favor
  // показывает противоположное направление (✕ вместо ✓).
  if(/отказано/i.test(s))return 'upheld';
  if(/удовлетворен\S?\s+частично/i.test(s))return 'partial';
  if(/удовлетворен/i.test(s))return 'reversed';
  if(/отменен/i.test(s))return 'reversed';
  return 'pending';
}
// «Исковый» словарь результата: текст говорит о судьбе ИСКА («ИСК (заявление)
// УДОВЛЕТВОРЕН ЧАСТИЧНО», «ОТКАЗАНО в удовлетворении иска»), а не обжалуемого
// решения («оставлено без изменения» / «изменено» / «отменено»). Такой текст
// встречается и на апелляционных карточках — трактовать его надо по роли
// банка, а не по апеллянту. Критерий сознательно строгий (обязательное
// «иск|заявлен»): «голое» «удовлетворено» на апел. карточке — это судьба
// частной ЖАЛОБЫ, для неё верна апелляционная семантика.
function isClaimResultWording(raw){
  const s=(raw||'').toLowerCase();
  if(!s)return false;
  if(/оставлен|изменен|отменен/.test(s))return false;
  return /иск|заявлен/.test(s)&&/удовлетворен|отказано/.test(s);
}
// Извлекает вердикт 1-й инст. из last_event, когда колонка «Результат»
// в карточке суда ещё пуста (мотивировка не опубликована). На карточке
// sudrf формулировки строго формализованы: «Иск (заявление, жалоба)
// УДОВЛЕТВОРЕН», «ОТКАЗАНО в удовлетворении…», «УДОВЛЕТВОРЕН ЧАСТИЧНО».
// Возвращает код в той же системе, что normalizeResult.
function extractFiVerdict(text){
  if(!text)return '';
  const s=text.toLowerCase();
  // Триггер — «вынесено решение по делу», иначе можно поймать ложное
  // «удовлетворении» в названии события вроде «об отложении…».
  if(!/вынесено\s+решение/i.test(s))return '';
  if(/отказано/.test(s))return 'upheld';
  if(/удовлетворен\S?\s+частично|частично\s+удовлетворен/.test(s))return 'partial';
  if(/удовлетворен/.test(s))return 'reversed';
  return '';
}
// ТЕРМИНАЛЬНЫЕ процессуальные завершения 1-й инст. без решения по существу.
// Зеркало extract_fi_verdict_from_events в scripts/update_cases.py: парсер
// держит такие дела со status="В производстве" (карточка суда не флипает
// «Решено»), поэтому фронт распознаёт исход сам — по тексту last_event.
// Возвращает каноничную строку для normalizeResult или ''. Сознательно НЕ
// матчит интерлокутив «оставлено без ДВИЖЕНИЯ» и «производство приостановлено».
function fiProceduralEnding(text){
  const s=(text||'').toLowerCase();
  if(!s)return '';
  if(/оставл\S*\s+без\s+рассмотрени/.test(s))return 'оставлено без рассмотрения';
  if(/прекращ\S*/.test(s)&&/производств/.test(s))return 'прекращено';
  // Присоединение к другому делу: карточка держит статус «В производстве»,
  // и без этой ветки дело числилось бы активным вечно.
  if(/присоединен\S*\s+к\s+другому\s+делу|(?:объединен|соединен)\S*\s+в\s+одно\s+производств/.test(s))return 'дело присоединено к другому делу';
  // Передача по подсудности — статус карточки «Решено» ставит суд, но поле
  // «Результат» иногда отстаёт от события (как у остальных завершений).
  if(/передан\S*\s+(?:по\s+подсудност|по\s+подведомств|на\s+рассмотрение\s+другого\s+суда)/.test(s))return 'передано по подсудности';
  return '';
}
function computeDetailedStatus(c){
  if(c.status==='decided')return 'decided';
  if(c.status==='returned')return 'returned';
  const evLow=(c.lastEvent||'').toLowerCase();
  const isFuture=c.nextDate&&dayDiff(c.nextDate,hearingTimezone(c))>=0;
  // "Приостановлено"
  if(evLow.includes('приостановлен'))return 'paused';
  // "Без движения" / "Оставлено без движения"
  if(c.nextDateLabel==='Без движения до'||evLow.includes('без движения'))return 'suspended';
  // "Отложено" — только если героистикой явно зафиксировано (см. nextDateLabel).
  // Старый фолбэк на «отложен» в тексте последнего события отключён:
  // в событиях часто встречается маркер «Определение судьи об отказе в отложении…»
  // и т.п., а дата размещения даёт ложные срабатывания.
  if(c.nextDateLabel==='Отложено до')return 'postponed';
  // Есть будущая дата заседания → тип из nextHearingType
  if(isFuture&&(c.nextDateLabel==='Заседание'||c.nextDateLabel==='Рассмотрение')){
    if(c.nextHearingType==='prep')return 'prep';
    if(c.nextHearingType==='prelim')return 'prelim';
    if(c.nextHearingType==='main')return 'main';
    return 'scheduled';
  }
  // Активное дело без будущей даты
  return 'awaiting';
}
const RESULT_LABELS={no_transfer:'Отказ в передаче',upheld:'Оставлено без изменения',reversed:'Отменено',partial:'Изменено частично',returned:'Возвращено',dismissed:'Прекращено',withdrawn:'Снято с рассмотрения',unconsidered:'Оставлено без рассмотрения',transferred:'Передано по подсудности',pending:'Ожидается'};
// Лейблы для 1-й инстанции: коды result (upheld/reversed/partial/...) переиспользуем,
// чтобы getResultFavor работал без правок, но текст бейджа — из «языка карточки суда».
// upheld в 1-й инст. = «отказано в иске», reversed = «иск удовлетворён».
const FI_RESULT_LABELS={upheld:'Отказано',reversed:'Удовлетворено',partial:'Удовлетворено частично',returned:'Возвращено',dismissed:'Прекращено',withdrawn:'Снято с рассмотрения',unconsidered:'Оставлено без рассмотрения',merged:'Присоединено',transferred:'Передано по подсудности',pending:'Ожидается'};
// Короткие формы ДЛЯ ПИЛЮЛИ результата (решение юриста 13.08.2026). Сокращаем
// ТОЛЬКО частичное удовлетворение: «Удовлетворено» одним словом в левую
// колонку карточки влезает даже на 320px (≈153px), а «Удовлетворено частично»
// — нет, и пилюля переносится в две строки. Полная формулировка живёт в
// тултипе пилюли и в «Результате» drawer'а; CSV-экспорт идёт своим словарём и
// не затронут.
const FI_RESULT_LABELS_SHORT={partial:'Удовл-но частично'};
// Знак исхода в пилюле. Виден ТОЛЬКО когда исход нейтрален для банка
// (favor='neutral'): при favorable/unfavorable buildFavorIcon рисует ✓/✕
// своим цветом. Отсюда требование к набору — знак должен говорить сам,
// без опоры на цвет. Геометрическая семья (⊘ ⊖ ⊕ ⊠ ◐) читается как «не
// рассмотрено / изъято / влилось / закрыто / наполовину»; правки 13.08.2026:
// «—» у Прекращено смысла не нёс и выглядел дефисом перед словом, «⇥»
// у Присоединено читался табуляцией, а «⊘» стоял сразу у двух исходов.
const RESULT_ICONS={no_transfer:'⊘',upheld:'✓',reversed:'✕',partial:'◐',returned:'↩',dismissed:'⊠',withdrawn:'⊖',unconsidered:'⊘',merged:'⊕',transferred:'→',pending:'…'};
const APPELLANT_MAP={'банк':'bank','сбербанк':'bank','пао сбербанк':'bank','иное лицо':'other','другая сторона':'other','ответчик':'other','истец':'other'};
// Сторона по процессуальному статусу подателя жалобы: ИСТЕЦ→plaintiff
// (соистец тоже), ОТВЕТЧИК→defendant; прокурор/заявитель/третье лицо
// стороной не являются → ''. Нужна для дел «Сбер — 3-е лицо»: там обе
// главные стороны не-банк и вычисление «не-Сбер сторона» не работает.
function appellantSideFromStatus(st){
  const s=(st||'').toUpperCase();
  const p=s.includes('ИСТЕЦ'),d=s.includes('ОТВЕТЧИК');
  return p&&!d?'plaintiff':d&&!p?'defendant':'';
}
// Маппинг enum'ов исхода кассации (см. classify_cassation_outcome
// в scripts/update_cases.py) → читаемые формулировки. Пустая строка =
// карточка ещё в производстве (исход не вынесен).
const CASS_RESULT_LABELS={
  cassation_dismissed_no_transfer:'Отказ в передаче',
  cassation_upheld:'Оставлено без изменения',
  cassation_modified:'Изменено',
  cassation_reversed:'Отменено',
  cassation_remanded:'Отменено и направлено на новое рассмотрение',
  cassation_terminated:'Прекращено / возвращено / отозвано',
  cassation_other:'Иной исход',
  '':'В производстве',
};
// Единая точка истины для бейджа стадии — используется в desktop-таблице,
// mobile-card, drawer-hero, блоке «Ближайшие». Без этого helper'а условие
// дрейфовало в трёх местах (см. правки кассации).
/* Корзина инстанции: та ступень, где сейчас фокус работы. ЕДИНЫЙ источник
 * истины для бейджа, фильтра инстанции и счётчиков сегментов. Переходные
 * стадии показываем как инстанцию, куда дело уже движется: как только подана
 * жалоба — ступень переключается. awaiting_relink = после кассационной отмены
 * ждём карточку нижестоящей, последний содержательный акт от КСОЮ → «Кассация».
 * ⚠️ Раньше бейдж группировал стадии, а фильтр сравнивал `c.stage` строго с
 * тремя своими значениями — дела в awaiting_appeal / cassation_watch /
 * cassation_pending (62 из 163 на 03.08.2026) не совпадали ни с одним и молча
 * исчезали из выдачи, хотя бейдж рядом писал «Апелляция». */
function stageGroup(c){
  const s=(c&&c.stage)||'appeal';
  if(s==='first_instance')return 'first_instance';
  if(s==='cassation'||s==='awaiting_relink')return 'cassation';
  return 'appeal';  // appeal, awaiting_appeal, cassation_watch, cassation_pending
}
function stageBadgeHtml(c){
  if(!c||!c.stage)return '';
  const g=stageGroup(c);
  if(g==='first_instance')return '<span class="badge badge-fi">1 инст.</span>';
  if(g==='cassation')return '<span class="badge badge-cassation">Кассация</span>';
  return '<span class="badge badge-appeal">Апелляция</span>';
}
// Бейдж «Обжалуется» — при стадии, когда жалоба подана, но карточка в
// следующей инстанции ещё не появилась. Направление однозначно вытекает
// из stage-бейджа («1 инст.» + «Обжалуется» = в апел., «Апелляция» +
// «Обжалуется» = в касс.), поэтому текст без уточнения. ⚠️ Связка со
// стадией ЗРИТЕЛЬНАЯ: на десктопе бейджи стоят в одной строке, в мобильной
// карточке «Обжалуется» с 14.08.2026 — строкой ниже, но прямо под стадией
// и по правому краю (решение юриста: в одной строке он отжимал номер дела).
function pendingAppealBadge(c){
  if(!c)return '';
  const s=c.stage;
  if(c.complaintTracking){
    if(s==='cassation'||s==='awaiting_relink')return '';
    const kinds=['first_instance','awaiting_appeal'].includes(s)?['appeal','cassation']:['cassation'];
    const states=kinds.map(k=>(c.complaintTracking[k]||{}).state);
    const label=states.includes('active')?'Обжалуется':states.includes('needs_review')?'Нужна проверка':states.includes('resolving')?'Результат уточняется':'';
    return label?`<span class="badge badge-pending-appeal">${label}</span>`:'';
  }
  if(c._fi&&c._fi.default_cancellation&&c._fi.default_cancellation.outcome==='cancelled')return '';
  if(s==='first_instance'&&(c.fiAppealFiled||c.fiSentToAppeal||c.fiCassationFiled||c.fiSentToCassation))
    return '<span class="badge badge-pending-appeal">Обжалуется</span>';
  if(s==='awaiting_appeal')
    return '<span class="badge badge-pending-appeal">Обжалуется</span>';
  if(s==='cassation_watch'&&(c.fiCassationFiled||c.fiSentToCassation))
    return '<span class="badge badge-pending-appeal">Обжалуется</span>';
  if(s==='cassation_pending')
    return '<span class="badge badge-pending-appeal">Обжалуется</span>';
  return '';
}
function currentComplaintBlocksArchive(c){
  if(c.complaintTracking)return Object.entries(c.complaintTracking).some(([kind,x])=>
    ['active','resolving','needs_review'].includes(x.state)||(kind==='cassation'&&
    (x.episodes||[]).some(e=>e.state==='historical'&&!e.outcome&&!e.withdrawn)));
  return !!(c.fiAppealFiled||c.fiSentToAppeal||c.fiCassationFiled||c.fiSentToCassation);
}
function complaintVerificationHtml(c){
  if(!c.complaintTracking)return '';
  return Object.entries(c.complaintTracking).filter(([,x])=>['resolving','needs_review'].includes(x.state)||(x.episodes||[]).some(e=>e.state==='resolving')||(x.resolved_cases||[]).length).map(([kind,x])=>{
    const v=x.verification||{};
    if(!['resolving','needs_review'].includes(x.state)&&!(x.episodes||[]).some(e=>e.state==='resolving'))return (x.resolved_cases||[]).map(r=>`<div class="drawer-freshness">Жалоба рассмотрена: ${escHtml(r.case_number)} · ${escHtml(CASS_RESULT_LABELS[r.outcome]||'')} · ${escHtml(r.decision_date)}${/^https:\/\/[^/]+\.sudrf\.ru\//i.test(r.url||'')?` · <a href="${escHtml(r.url)}" target="_blank" rel="noopener noreferrer">Карточка суда</a>`:''}</div>`).join('');
    const links=(v.links||[]).filter(u=>/^https:\/\/[^/]+\.sudrf\.ru\//i.test(u));
    return `<div class="drawer-freshness"><b>${x.state==='needs_review'||v.attempts>=3?'Нужна проверка':'Результат уточняется'} · ${kind==='appeal'?'апелляция':'кассация'}</b><div>${escHtml(v.reason||'Жалоба рассмотрена, итог пока не подтверждён.')}</div>${v.last_attempt_at?`<div>Последняя попытка: ${formatDate(v.last_attempt_at)}</div>`:''}${v.last_error?`<div>${escHtml(v.last_error)}</div>`:''}${links.map((u,i)=>`<a href="${escHtml(u)}" target="_blank" rel="noopener noreferrer">Источник ${i+1}</a>`).join(' · ')}</div>`;
  }).join('');
}

let allCases=[],filteredCases=[],sortField='relevance',sortDir='desc';
// Трек «Иски банка» (банк — истец): ленивая трёхступенчатая загрузка.
// 1) Вход в картотеку → cases_bank.json (лёгкий список БЕЗ events);
// 2) первый клик чипа «Архив» → cases_bank_archive.json (ensureBankArchive);
// 3) первое открытие drawer → cases_bank_(archive_)events.json — события
//    подставляются всем делам датасета разом (ensureBankEvents).
// bankFileExists — HEAD-проба + персист BANK_EXISTS_KEY (офлайн).
let bankCases=[],bankLoaded=false,bankViewActive=false,bankFileExists=false;
let bankArchiveLoaded=false;
// archived_count из корня cases_bank.json (пишет прогон): размер горячего
// bank-архива ДО его ленивой загрузки — иначе «в архиве: N» взять неоткуда.
let bankArchivedMeta=null;
let bankListLoading=null,bankArchiveLoading=null;
// Состояние ленивых events-файлов трека: active — по активным делам,
// archive — по горячему архиву (свой файл, грузится отдельно).
const _bankEventsState={active:{loaded:false,loading:null},archive:{loaded:false,loading:null}};
// Кросс-поиск: после неудачной фоновой загрузки bank-списка не ретраим её
// на каждый ввод в поиск (loadBankDataset ошибку глотает — флаг свой).
let _crossHintLoadFailed=false;
// Группы глобального поискового хвоста. Текущий раздел всегда остаётся первым,
// затем идут остальные без дублей в порядке «Мои → Основные → Иски банка».
// Хвост живёт в filteredCases: на нём завязаны drawer, клавиатурный фокус и
// пагинация. searchGroups хранит границы и подписи отдельных групп.
let crossCount=0;
let searchGroups=[];
// Пагинация рендера (сбрасывается в applyFilters).
let renderLimit=RENDER_CHUNK;
let newCaseNumbers=new Set();
let newBankCaseKeys=new Set();
// Снимок предыдущего визита фиксируем отдельно для каждого трека. Фоновая
// догрузка и повторный рендер не должны снимать отметки текущего визита.
const knownCaseBaselines=new Map();
const dismissedNewBanners=new Set();
let archivedCount=0;
let readCases=new Set();           // основные: номер; банк: bank:домен|номер (persistent)
let activeCaseNumber=null;         // номер дела, открытого в drawer
let drawerStage=null;              // 'fi' | 'ap' — активная вкладка в drawer при двух стадиях
let focusedRowIdx=-1;              // индекс строки под фокусом для keyboard-навигации
let userNotes={};                  // локальные заметки по номеру дела

// Восстановление persistent-состояния
try{
  const r=localStorage.getItem(READ_CASES_KEY);
  if(r)readCases=new Set(JSON.parse(r));
  const n=localStorage.getItem(NOTES_KEY);
  if(n)userNotes=JSON.parse(n);
  const sp=localStorage.getItem(SORT_PREF_KEY);
  if(sp){const p=JSON.parse(sp);if(p.field){sortField=p.field;sortDir=p.dir||'desc';}}
}catch(e){}

/* ===== Relative dates & accent helpers ===== */
function dayDiff(dateStr,timezone){
  if(!dateStr)return null;
  const d=Date.parse(dateStr+'T00:00:00Z');
  if(!Number.isFinite(d))return null;
  const r=(typeof window!=='undefined'&&window.REGION_INFO)||{};
  const zone=timezone||r.timezone||'Asia/Yekaterinburg',minute=Math.floor(Date.now()/60000);
  const cache=dayDiff._today||(dayDiff._today=new Map());
  let today=cache.get(zone);
  if(!today||today.minute!==minute){
    const ps=new Intl.DateTimeFormat('en-GB',{timeZone:zone,year:'numeric',month:'2-digit',day:'2-digit'}).formatToParts(Date.now());
    const p=n=>+ps.find(x=>x.type===n).value;
    today={minute,utc:Date.UTC(p('year'),p('month')-1,p('day'))};cache.set(zone,today);
  }
  return Math.round((d-today.utc)/86400000);
}
/* Чистая часть relativeDateText: текст из числа дней, без Date и локали.
 * Ветка «день недели» (7–14 дней) остаётся в relativeDateText — ей нужен
 * Date. Исполняется в node поведенческим тестом (test_frontend_timeline). */
function relTextFromDays(d){
  if(d===null||d===undefined)return '';
  if(d===0)return 'сегодня';
  if(d===1)return 'завтра';
  if(d===-1)return 'вчера';
  if(d>1&&d<=6)return 'через '+d+(d<5?' дня':' дней');
  if(d<-1&&d>=-6)return d*-1+(d*-1<5?' дня':' дней')+' назад';
  return '';
}
function relativeDateText(dateStr,timezone){
  const d=dayDiff(dateStr,timezone);
  const t=relTextFromDays(d);
  if(t)return t;
  if(d!==null&&d>=7&&d<=14){const days=['вс','пн','вт','ср','чт','пт','сб'];const dd=new Date(dateStr+'T00:00:00');return days[dd.getDay()];}
  return '';
}
/* Возвращает accent-класс строки. Приоритет: new > today > soon > win > loss > archive */
function rowAccent(c){
  if(isNewCase(c)&&!isCaseRead(c))return 'accent-new';
  // scheduled и отложено до/без движения: следим за ближайшей датой
  if(c.status==='active'&&c.nextDate){
    const d=dayDiff(c.nextDate,hearingTimezone(c));
    if(d!==null&&d>=0&&d<=1)return 'accent-today';
    if(d!==null&&d>1&&d<=7)return 'accent-soon';
  }
  if(c.status==='decided'){
    const f=getResultFavor(c);
    if(f==='favorable')return 'accent-win';
    if(f==='unfavorable')return 'accent-loss';
  }
  if(isArchived(c))return 'accent-archive';
  return '';
}
function saveReadCases(){
  try{localStorage.setItem(READ_CASES_KEY,JSON.stringify([...readCases]));}catch(e){}
}
function caseReadKey(c){
  return c._bankTrack?'bank:'+bankCaseKey(c):c.caseNumber;
}
function isCaseRead(c){
  return readCases.has(caseReadKey(c));
}
function markCaseRead(c){
  const key=caseReadKey(c);
  if(readCases.has(key))return;
  readCases.add(key);saveReadCases();
}

function computeDerived(c){
  // searchBlob — склеенная в нижний регистр строка для поиска;
  // архивность — по «возрасту» даты решения;
  // timestamps — для сортировки без повторного new Date().
  const searchBlob=[c.caseNumber,c.fiCaseNumber||'',c.appealCaseNumber||'',c.plaintiff,c.defendant,c.category,c.firstInstanceCourt,c.lastEvent,c.notes].join(' ').toLowerCase();
  let archived=false;
  // 30-дневная легаси-эвристика применима только к делам, у которых стадия
  // не управляется state-machine'ом бэкенда. cassation_watch / cassation_pending —
  // это активные стадии (ждём касс. жалобу), их архивацию решает скрипт через
  // is_case_archived() и cases_archive.json. Без этого исключения апелляция,
  // решённая >30 дней назад, исчезала с экрана, хотя кассация ещё не подана.
  // first_instance + поданная жалоба — фактически «awaiting_appeal» (парсер
  // ещё не подтянул дату из вкладки «Обжалование решений»). Архивировать
  // нельзя — иначе дело пропадёт с экрана раньше, чем переедет в апел. суд.
  const fiHasFiledAppeal=currentComplaintBlocksArchive(c);
  // cassation / awaiting_relink — также архивирует state-machine на бэке
  // (CASSATION_ACT_ARCHIVE_DAYS=30, CASSATION_NO_ACT_PUBLISH_DAYS=45).
  // Без этого исключения кассац. дело со status=decided (см. фикс ниже
  // через cs.outcome) уходит под 30-дневный легаси-фильтр и исчезает
  // с экрана раньше публикации мотивированного определения.
  const stageManaged=c.stage==='cassation_watch'||c.stage==='cassation_pending'||c.stage==='awaiting_appeal'||c.stage==='cassation'||c.stage==='awaiting_relink'||fiHasFiledAppeal;
  if(c.status==='decided'&&c.stage==='first_instance'&&c._fi&&!stageManaged){
    // Решённое дело 1-й инст.: окно на апел. жалобу по ГПК (зеркало
    // is_case_archived → fi_appeal_window_end), а не плоские ARCHIVE_DAYS.
    archived=fiAppealWindowPassed(c._fi);
  }else if((c.status==='decided'||c.status==='returned')&&!stageManaged){
    const decisionDate=c.lastEventDate||c.dateReceived;
    if(decisionDate){
      const d=new Date(decisionDate);
      if(!isNaN(d))archived=(Date.now()-d.getTime())/(1000*60*60*24)>ARCHIVE_DAYS;
    }
  }
  const toTs=s=>s?new Date(s||'1970-01-01').getTime():0;
  return{
    searchBlob:searchBlob,
    archived:archived,
    tsDateReceived:toTs(c.dateReceived),
    tsNextDate:toTs(c.nextDate),
    tsLastEventDate:toTs(c.lastEventDate),
  };
}
function parseDate(s){if(!s)return '';const m=s.match(/(\d{1,2})\.(\d{1,2})\.(\d{4})/);if(m)return`${m[3]}-${m[2].padStart(2,'0')}-${m[1].padStart(2,'0')}`;if(/^\d{4}-\d{2}-\d{2}/.test(s))return s.slice(0,10);return s;}
function formatDate(d){if(!d)return'—';const iso=/^(\d{4})-(\d{2})-(\d{2})$/.exec(d);if(iso)return iso[3]+'.'+iso[2]+'.'+iso[1];try{const dt=new Date(d);if(isNaN(dt))return d;return dt.toLocaleDateString('ru-RU');}catch{return d;}}
function escHtml(s){if(!s)return'';return s.replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;').replace(/"/g,'&quot;');}

/* ========== JSON Case Conversion ========== */
function buildCourtLink(linkRaw,domain,deloId,srvNum,newOverride){
  if(!linkRaw)return '';
  // Pipe format: "case_id|case_uid"
  const pm=linkRaw.match(/^(\d+)\|([a-f0-9-]+)$/);
  if(pm){
    if(!domain)return '';
    const did=deloId||5;
    const srv=srvNum||1;
    // КСОЮ (delo_id=2800001) требует new=2800001 — отдельная ветка API.
    // FI: new=0; апел.: new=5; кассация: new=2800001 (см. CLAUDE.md).
    const newParam=(typeof newOverride==='number')?newOverride:(did===5?5:0);
    return`https://${domain}/modules.php?name=sud_delo&srv_num=${srv}&name_op=case&case_id=${pm[1]}&case_uid=${pm[2]}&delo_id=${did}&new=${newParam}`;
  }
  if(/^https?:\/\//.test(linkRaw))return linkRaw;
  return '';
}
function stageCourtLink(stage,card){
  if(!card||!card.link)return '';
  if(stage==='cs'){
    // Президиум может находиться на сайте облсуда. Для старых записей без домена берём КСОЮ региона.
    const ks=regionCassation();
    const domain=card.court_domain||ks?.domain||'7kas.sudrf.ru';
    const did=card.delo_id||ks?.delo_id||2800001;
    return buildCourtLink(card.link,domain,did,card.srv_num,card.delo_id||ks?.new||2800001);
  }
  if(stage==='ap'){
    let domain=card.court_domain;
    if(!domain){
      const courts=window.REGION_INFO?.appeal_courts||[];
      const court=courts.length===1?courts[0]:courts.find(c=>c.name===card.court);
      domain=court?.domain||(!courts.length&&!STORAGE_NS?'oblsud--hmao.sudrf.ru':'');
    }
    return buildCourtLink(card.link,domain,card.delo_id||5,card.srv_num);
  }
  return buildCourtLink(card.link,card.court_domain,card.delo_id||1540005,card.srv_num);
}
function jsonToCase(j){
  const fi=j.first_instance||{};
  const ap=j.appeal||{};
  const cs=j.cassation||{};
  const stage=j.current_stage||'appeal';
  // Primary data comes from the active stage. cassation_watch / cassation_pending —
  // апелляция уже прошла, но ещё не начата кассация: самое актуальное событие
  // лежит в ap (результат, дата, ссылка). Без этого страница показывает
  // пустой fi и лепит «Не назначено» вместо «Рассмотрено».
  const isCass=isCassationStage({stage})&&!!cs.case_number;
  const isAppeal=(stage==='appeal'||stage==='cassation_watch'||stage==='cassation_pending')&&ap.case_number;
  const primary=isCass?cs:(isAppeal?ap:fi);
  // Для дел в кассации основной ID карточки — 8Г-XXX (cassation.case_number).
  // Исходный j.id сохраняется в caseObj.rawId: bare(rawId) — канонический
  // ключ watchlist (см. buildWatchCanonMap), к которому звезда сводит любую
  // форму номера, чтобы не «осиротеть» при смене caseNumber.
  const caseNumber=isCass?cs.case_number:(isAppeal?ap.case_number:j.id);
  const link=stageCourtLink(isCass?'cs':isAppeal?'ap':'fi',primary);
  const evText=primary.last_event||'';
  const sl=(primary.status||'').toLowerCase();
  let rs=primary.result||'';
  // Кассация: блок не имеет полей status/last_event/result, поэтому
  // маркер «дело рассмотрено КСОЮ» — это непустой cs.outcome (enum,
  // см. classify_cassation_outcome в scripts/update_cases.py). Подкладываем
  // человеко-читаемый лейбл в rs, чтобы normalizeResult ниже сматчил
  // тот же код, что для апелляции (cassation_upheld →
  // «оставлено без изменения» → 'upheld' → favor-icon работает).
  if(isCass && !rs && cs.outcome){
    rs=CASS_RESULT_LABELS[cs.outcome]||'';
  }
  // 1-я инст.: терминальное процессуальное завершение («оставлено без
  // рассмотрения» / «прекращено») парсер держит со status="В производстве".
  // Распознаём по last_event — иначе дело с прошедшим заседанием висит как
  // «Не назначено» вместо «Рассмотрено».
  const fiEnding=(!isCass && !isAppeal)?fiProceduralEnding(evText):'';
  const baseStatus=(
    /решен|рассмотрен/i.test(sl) ||
    /вынесено\s+решение/i.test(evText) ||
    /передан[оа]\s+в\s+архив|сдан[оа]\s+в\s+архив/i.test(evText) ||
    !!fiEnding ||
    (isAppeal && rs && rs.trim().length>0) ||
    (isCass && cs.outcome && cs.outcome.trim().length>0)
  )?'decided':'active';
  // Если 1-я инст. фактически решена (по last_event), а парсер ещё не
  // подхватил «Результат» из карточки суда — извлекаем вердикт вручную.
  if(!isAppeal && baseStatus==='decided' && (!rs||!rs.trim())){
    const v=extractFiVerdict(evText);
    if(v){
      // Подсовываем строку, которую normalizeResult ниже преобразует в код.
      rs=v==='upheld'?'Отказано в удовлетворении иска'
        :v==='partial'?'Иск удовлетворен частично'
        :'Иск удовлетворен';
    }else if(fiEnding){
      // «оставлено без рассмотрения» / «прекращено» → normalizeResult →
      // 'unconsidered' / 'dismissed'.
      rs=fiEnding;
    }
  }
  // Источник результата: favor и словарь лейблов зависят от того, ЧЬЁ это
  // решение (1-я инст. / апелляция / кассация), а не от current_stage —
  // в awaiting_appeal результат от 1-й инстанции, в awaiting_relink — от кассации.
  // Апелляционная карточка с «исковым» словарём («ИСК УДОВЛЕТВОРЕН…»)
  // говорит о судьбе иска, а не жалобы — читается по роли банка, как 1-я инст.
  let resultSource=isCass?'cassation':(isAppeal?'appeal':'fi');
  if(resultSource==='appeal'&&isClaimResultWording(rs))resultSource='fi';
  // Appellant. Источники в порядке приоритета:
  // 1) ap.appellant_is_bank / appellant_status — новый формат от парсера 1-й
  //    инст. (Этап «Кассатор»): имя в appellant, метаданные в отдельных полях.
  // 2) ap.appellant как роль ("Истец"/"Ответчик"/"Иное лицо") через APPELLANT_MAP —
  //    legacy-формат до 2026-05. Только когда ключа appellant_is_bank нет
  //    ВОВСЕ (undefined): JSON null = «парсер знает, что определить нельзя»
  //    (роль апеллянта совпала с ролью банка при нескольких соответчиках) —
  //    из такой записи выводить 'other' нельзя.
  // 3) Regex по last_event — самый старый fallback (CSV-only данные).
  let appellant='';
  if(ap.appellant_is_bank===true)appellant='bank';
  else if(ap.appellant_is_bank===false&&(ap.appellant||ap.appellant_status))appellant='other';
  if(!appellant&&ap.appellant_is_bank===undefined){
    const apellRaw=(ap.appellant||'').toLowerCase();
    appellant=APPELLANT_MAP[apellRaw]||'';
  }
  // 2.5) Апеллянт из карточки 1-й инст. (fi.appeal_appellant_*) — источник
  //      для раннего окна first_instance/awaiting_appeal, когда блока appeal
  //      ещё нет. Бейдж не ставим для третьего/иного лица, чтобы он не
  //      «уехал» на неверную главную сторону, и не ставим при
  //      неопределённом is_bank (null/undefined) — 'other' только когда
  //      парсер явно сказал «не банк».
  if(!appellant){
    if(fi.appeal_appellant_is_bank===true)appellant='bank';
    else if(fi.appeal_appellant_is_bank===false&&fi.appeal_appellant_status&&fi.appeal_appellant_status!=='Иное лицо'&&fi.appeal_appellant_status!=='Третье лицо')appellant='other';
  }
  if(!appellant&&evText){
    if(/жалоб[аы]?.{0,5}(сбербанк|пао сбер)/i.test(evText))appellant='bank';
    else if(/жалоб[аы]?.{0,30}(истц|ответчик|заявител)/i.test(evText)&&!/сбербанк|пао сбер/i.test(evText))appellant='other';
  }
  // Сторона подателя апел. жалобы — для дел «Сбер — 3-е лицо» (в VM обе
  // главные стороны не-банк, схема «бейдж на не-Сбер сторону» не работает).
  // Цепочка приоритетов зеркалит appellant выше: новый формат (status при
  // is_bank=false) → legacy-роль в ap.appellant → ранний источник из
  // карточки 1-й инст. (fi.appeal_appellant_*, кейс 2-5405/2026 в
  // awaiting_appeal, когда блока appeal ещё нет).
  let appellantSide='';
  if(ap.appellant_is_bank===false)appellantSide=appellantSideFromStatus(ap.appellant_status);
  else if(ap.appellant_is_bank===undefined)appellantSide=appellantSideFromStatus(ap.appellant); // legacy-роль
  if(!appellantSide&&fi.appeal_appellant_is_bank===false)appellantSide=appellantSideFromStatus(fi.appeal_appellant_status);
  if(appellant==='bank')appellantSide='';
  // Следующая значимая дата из карточки дела
  let nextDate='',nextDateLabel='';
  const hearingDateRaw=primary.hearing_date||'';
  const hearingTime=primary.hearing_time||'';
  const primaryEvents=Array.isArray(primary.events)?primary.events:[];
  if(hearingDateRaw){
    nextDate=parseDate(hearingDateRaw);
    const evLow=evText.toLowerCase();
    if(evLow.includes('рассмотрен')&&evLow.includes('отложен'))nextDateLabel='Отложено до';
    else if(/оставлен[оа]?\s+без\s+движения/i.test(evLow)||evLow.includes('без движения'))nextDateLabel='Без движения до';
    else nextDateLabel='Заседание';
    // Настоящий «перенос» — если в истории есть реально прошедшее осн. СЗ,
    // отличное от нового назначения. Строгая проверка по events[] вместо
    // регекс-матча даты из текста last_event: дата в тексте — это дата
    // размещения, а не проведения, и часто стоит в прошлом.
    if(nextDateLabel==='Заседание'&&hasHeldPriorMainHearing(primaryEvents,nextDate)){
      nextDateLabel='Отложено до';
    }
  }else if(evText){
    const evLow=evText.toLowerCase();
    const isAdmin=/сдано в отдел|передано в экспедиц|передача дела судь|вынесено решение|составлено мотивированн|передан[оа] в архив|сдан[оа] в архив|регистрация дела|поступил[оа] в суд/i.test(evText);
    if(!isAdmin){
      const dateMatch=evText.match(/(\d{1,2})\.(\d{1,2})\.(\d{4})/);
      if(dateMatch){
        const extractedDate=`${dateMatch[3]}-${dateMatch[2].padStart(2,'0')}-${dateMatch[1].padStart(2,'0')}`;
        if(evLow.includes('назначен')||evLow.includes('заседан'))
          {nextDate=extractedDate;nextDateLabel='Заседание';}
        else if(evLow.includes('рассмотрен')&&evLow.includes('отложен'))
          {nextDate=extractedDate;nextDateLabel='Отложено до';}
        else if(/оставлен[оа]?\s+без\s+движения/i.test(evLow)||evLow.includes('без движения'))
          {nextDate=extractedDate;nextDateLabel='Без движения до';}
        else if(evLow.includes('рассмотрен'))
          {nextDate=extractedDate;nextDateLabel='Рассмотрение';}
        else{nextDate=extractedDate;nextDateLabel='Событие';}
      }
    }
  }
  // Производство приостановлено (экспертиза, розыск и т.п.): дата прошедшего
  // заседания — не «следующая», а эвристика hasHeldPriorMainHearing превращает
  // её в ложное «Отложено до <вчера>» (кейс 33-3793/2026, 02.07.2026 —
  // экспертиза). Бейдж paused (computeDetailedStatus по тому же маркеру)
  // несёт смысл, дату прячем до возобновления производства.
  if((evText||'').toLowerCase().includes('приостановлен')){
    nextDate='';nextDateLabel='';
  }
  // FI/апелляция: в карточке ПИ ГАС-Правосудие срок устранения недостатков
  // не публикуется — regex выхватывает из текста события дату публикации
  // определения, а не дедлайн. Лучше прочерк, чем дезориентирующая дата.
  // Кассация использует структурный suspended_until ниже.
  if(nextDateLabel==='Без движения до'&&stage!=='cassation'){
    nextDate='';
  }
  // Кассация: «Жалоба оставлена без движения до DD.MM.YYYY». Перебивает
  // эвристики выше — статус явный и приоритетный, чтобы в шапке drawer'а
  // и в карточке списка показывался чип «б/дв. до …», а smart-skip на
  // бэке корректно скипал дело до этой даты.
  // НО: если уже назначено рассмотрение позже suspended_until (hearing_date
  // в блоке) — «без движения» отменено, не перебиваем.
  if(stage==='cassation'&&cs.suspended_until){
    const su=parseDate(cs.suspended_until);
    const hd=parseDate(cs.hearing_date||'');
    if(!hd||su>hd){
      nextDate=su;
      nextDateLabel='Без движения до';
    }
  }
  // Тип ближайшего будущего заседания — из events[] активной стадии
  // (беседа/предв./осн.). Если события не найдены — остаётся null.
  // ⚠️ Фолбэк на текст последнего события (ниже) нужен картотеке «Иски банка»:
  // там events грузятся лениво (ensureBankEvents, при открытии drawer), и в
  // списке их НЕТ — все заседания показывались общим «Назначено», хотя в
  // основной картотеке рядом стоят «Беседа»/«Предв-ое СЗ»/«Основное СЗ».
  let nextHearingType=null;
  if(nextDate&&primaryEvents.length){
    // Ищем событие, чья дата совпадает с nextDate; если таких несколько —
    // берём последнее (по порядку в массиве, в парсере обычно хронологический).
    let match=null;
    for(const e of primaryEvents){
      if(!e||!e.date)continue;
      const d=parseDate(e.date);
      if(d===nextDate){
        const k=classifyEvent(e.text);
        if(k)match=k;
      }
    }
    nextHearingType=match;
  }else if(nextDate&&!primaryEvents.length){
    // Список без events (bank-картотека): тип берём из текста последнего
    // события. last_event не обязан быть строкой самого заседания — но
    // фолбэк односторонний: классификатор либо узнаёт заголовок заседания,
    // либо возвращает null и бейдж остаётся прежним «Назначено». Сверка с
    // настоящими events по 478 делам трека (14.08.2026): 355 попаданий,
    // 123 «молчания», НИ ОДНОЙ ошибки типа; а среди дел с БУДУЩИМ заседанием
    // (только там бейдж и виден) уточнены 264 из 264 — все «молчания» пришлись
    // на прошедшие заседания, где last_event уже пост-решенческий («сдано в
    // отдел», «изготовлено мотивированное решение», «копия возвратилась»).
    nextHearingType=classifyEvent(evText);
  }
  // «Рассмотрение начато с начала» — маркер в первой инстанции (чаще всего),
  // но по ГПК может встречаться и на стадии апелляции с правилами 1-й инст.
  // Параллельно фиксируем последнюю дату такого события — для тултипа.
  const fiEvents=Array.isArray(fi.events)?fi.events:[];
  const apEvents=Array.isArray(ap.events)?ap.events:[];
  let restartFromScratch=false,restartDate='';
  for(const e of [...fiEvents,...apEvents]){
    const t=(e&&e.text)||'';
    if(!/рассмотрени\S*\s+дела\s+начато\s+с\s+начала/i.test(t))continue;
    restartFromScratch=true;
    const ed=parseDate((e&&e.date)||'');
    if(ed&&ed>restartDate)restartDate=ed;
  }
  // Переход апелляции к правилам производства в суде первой инстанции (ч.5 ст.330 ГПК).
  // Стандартные формулировки включают «о переходе к рассмотрению дела по правилам
  // производства в суде первой инстанции» и «перейти к рассмотрению… по правилам…».
  const appealToFirstInstanceRules=apEvents.some(e=>{
    const t=((e&&e.text)||'').toLowerCase();
    return /по\s+правилам\s+производства\s+в\s+суде\s+первой\s+инстанции/.test(t)||
           /перейти\s+к\s+рассмотрени\S*\s+по\s+правилам/.test(t);
  });
  const roleLow=(j.bank_role||'Ответчик').toLowerCase();
  const caseObj={
    caseNumber:caseNumber,
    // Исходный id из cases.json — канон watchlist: bare(rawId) == форме,
    // которую Worker кладёт в KV (см. buildWatchCanonMap/canonCaseNumber).
    rawId:j.id||'',
    stage:stage,
    fiCaseNumber:fi.case_number||'',
    materialNumber:fi.material_number||'',
    // Исполнительные листы (трек исков банка): записи вкладки «ИСПОЛНИТЕЛЬНЫЕ
    // ЛИСТЫ» карточки 1-й инст. У основной базы поля нет — пустой список.
    writs:fi.writs||[],
    appealCaseNumber:ap.case_number||'',
    dateReceived:parseDate(isCass?(cs.filing_date||fi.filing_date||''):isAppeal?(ap.filing_date||fi.filing_date||''):(fi.filing_date||'')),
    plaintiff:j.plaintiff||'',
    defendant:j.defendant||'',
    category:(j.category||'').split('→').pop().trim(),
    firstInstanceCourt:fi.court||'',
    firstInstanceJudge:fi.judge||'',
    appealCourt:ap.court||'',
    appellateJudge:ap.judge_reporter||'',
    sberbankRole:ROLE_MAP[roleLow]||roleLow||'defendant',
    status:baseStatus,
    lastEvent:evText,
    lastEventDate:parseDate(primary.event_date||''),
    hasPublishedActs:!!(primary.act_published),
    actDate:parseDate(primary.act_date||''),
    result:normalizeResult(rs),
    resultRaw:rs,
    resultSource:resultSource,
    link:link,
    notes:j.notes||'',
    appellant:appellant,
    nextDate:nextDate,
    nextDateLabel:nextDateLabel,
    nextHearingType:nextHearingType,
    restartFromScratch:restartFromScratch,
    restartDate:restartDate,
    appealToFirstInstanceRules:appealToFirstInstanceRules,
    hearingTime:hearingTime,
    // Кассация: код исхода (enum) + читаемый текст рассчитываются в drawer'е
    // через CASS_RESULT_LABELS. cassAppellant* — данные кассатора для бейджа
    // «Кассатор» (отдельные от c.appellant — там апеллянт по апел. жалобе).
    // Намеренно БЕЗ гейта на cs.case_number (в отличие от _cs): в
    // cassation_pending карточки 7kas ещё нет, но кассатор уже предзаполнен
    // парсером 1-й инст. — бейдж должен быть виден (кейс 2-208/2026).
    cassationCaseNumber:cs.case_number||'',
    cassationOutcome:cs.outcome||'',
    cassationCourt:cs.court||'',
    cassationJudge:cs.judge||'',
    cassAppellant:cs.appellant||'',
    cassAppellantStatus:cs.appellant_status||'',
    cassAppellantIsBank:!!cs.appellant_is_bank,
    appellantSide:appellantSide,
    discoveredViaCassation:!!j.discovered_via_cassation,
    // Флаги жалоб с 1-й инст. — нужны фронту, чтобы НЕ архивировать
    // first_instance, когда апел./касс. жалоба уже подана, но дата ещё
    // не извлечена парсером (state-machine остаётся first_instance).
    // См. кейс 2-208/2026: без этого фронт прятал дело по 30-дневному
    // правилу, хотя апелляция подана.
    fiAppealFiled:!!fi.appeal_filed,
    fiCassationFiled:!!fi.cassation_filed,
    fiSentToCassation:!!fi.sent_to_cassation,
    fiSentToAppeal:!!fi.sent_to_appeal,
    // Даты жалоб в VM не дублируем: «Ключевые даты» читают их из c._fi
    // напрямую (там же нужны сырые sent_to_*_date), а прежние четыре
    // fi*Date-поля никто не читал.
    // JSON-specific: full stage data for detail view
    _fi:fi,
    complaintTracking:j.complaint_tracking||null,
    _ap:ap.case_number?ap:null,
    _cs:cs.case_number?cs:null,
  };
  caseObj.detailedStatus=computeDetailedStatus(caseObj);
  caseObj.computed=computeDerived(caseObj);
  return caseObj;
}
function isSberbank(s){return/сбербанк|ПАО Сбер/i.test(s);}
// Возвращает экранированную строку, в которой подсвечены вхождения
// "ПАО Сбербанк" / "Сбербанк" — а остальной текст остаётся обычным.
function highlightSberbank(s){
  if(!s)return'';
  const esc=escHtml(s);
  return esc.replace(/ПАО\s*Сбербанк|Сбербанк/g,m=>`<span class="party-sberbank">${m}</span>`);
}
function shortParty(s){
  if(!s)return'';
  const W='[а-яА-ЯёЁa-zA-Z0-9]+';
  // МТУ — all long variants → МТУ Росимущества
  s=s.replace(new RegExp('(?:Российская Федерация в лице )?[Мм]ежрегиональн'+W+'\\s+территориальн'+W+'\\s+управлени'+W+'\\s+[Фф]едеральн'+W+'\\s+агентств'+W+'\\s+по\\s+управлени'+W+'\\s+[Гг]осударственн'+W+'\\s+имуществ'+W+'\\s+в\\s+Тюменской области','gi'),'МТУ Росимущества');
  s=s.replace(new RegExp('[Мм]ежрегиональн'+W+'\\s+территориальн'+W+'\\s+управлени'+W+'\\s+[Фф]едеральн'+W+'\\s+агентств'+W+'\\s+по\\s+Тюменской области','gi'),'МТУ Росимущества');
  s=s.replace(new RegExp('[Мм]ежрегиональн'+W+'\\s+территориальн'+W+'\\s+управлени'+W+'\\s+Росимущества в Тюменской области','gi'),'МТУ Росимущества');
  s=s.replace(/МТУ Росимуществ[оа]?\s*(в|по)\s+Тюменской области[^,]*/gi,'МТУ Росимущества');
  // Remove regional suffixes after МТУ Росимущества
  s=s.replace(/МТУ Росимущества,?\s*Ханты-Мансийск[^,]*округе[^,]*(,\s*Ямало-Ненецк[^,]*округе[^,]*)?/gi,'МТУ Росимущества');
  s=s.replace(/МТУ Росимущества,?\s*ХМАО-Югре,?\s*ЯНАО/gi,'МТУ Росимущества');
  // Сбербанк — all long variants → ПАО Сбербанк
  s=s.replace(/Публичное акционерное общество\s*[«"]?Сбербанк[^»"]*[»"]?/gi,'ПАО Сбербанк');
  s=s.replace(/ПАО\s*[«"]?Сбербанк[^»"]*[»"]?\s*в лице[^,]*/gi,'ПАО Сбербанк');
  s=s.replace(/ПАО Сбербанк\s*-\s*Югорское[^,]*/gi,'ПАО Сбербанк');
  s=s.replace(/ПАО Сбербанк,\s*в лице[^,]*/gi,'ПАО Сбербанк');
  s=s.replace(/Сбербанк России ПАО/gi,'ПАО Сбербанк');
  s=s.replace(/ПАО Сбербанк России/gi,'ПАО Сбербанк');
  s=s.replace(/ПУБЛИЧНОЕ АКЦИОНЕРНОЕ ОБЩЕСТВО СБЕРБАНК РОССИИ/g,'ПАО Сбербанк');
  // город/города → г.
  s=s.replace(/\bгорода\s+/gi,'г. ').replace(/\bгород\s+/gi,'г. ');
  // Deduplicate "ПАО Сбербанк, ПАО Сбербанк" → "ПАО Сбербанк"
  s=s.replace(/(ПАО Сбербанк)(?:,\s*ПАО Сбербанк)+/gi,'$1');
  // Clean up: double commas, leading/trailing commas
  s=s.replace(/,\s*,/g,',').replace(/^\s*,\s*/,'').replace(/\s*,\s*$/,'').trim();
  return s;
}

/* Determine if result is favorable for the bank.
   Ветвление — по ИСТОЧНИКУ результата (c.resultSource), а не по стадии:
   в awaiting_appeal результат всё ещё от 1-й инстанции, а current_stage уже
   не 'first_instance'. Результат 1-й инст. (и «исковый» словарь на апел.
   карточке) читается по роли банка и исходу иска. В апелляции/кассации favor
   ведёт АПЕЛЛЯНТ (не номинальная роль банка): даже если Сбер — третье лицо,
   его успешная жалоба = favorable. Жалоба, не достигшая цели
   (возвращено/прекращено/снято), — unfavorable для апеллянта и favorable
   для противоположной стороны (предыдущее решение устояло).
*/
function getResultFavor(c){
  if(!c.result||c.result==='pending')return 'neutral';
  // Банк — 3-е лицо: исход по существу ему безразличен, кроме случая, когда он сам апеллировал.
  if(c.sberbankRole==='third_party'){
    const tpApp=(c.resultSource==='cassation'&&c.cassAppellant)
      ?(c.cassAppellantIsBank?'bank':'other'):c.appellant;
    if(tpApp!=='bank')return 'neutral';
    if(c.result==='returned'||c.result==='withdrawn'||c.result==='dismissed'||c.result==='unconsidered')return 'unfavorable';
    if(c.result==='reversed'||c.result==='partial')return 'favorable';
    if(c.result==='upheld')return 'unfavorable';
    return 'neutral';
  }
  // Защитный дефолт 'appeal' — для legacy-объектов без resultSource.
  if((c.resultSource||'appeal')==='fi'){
    if(c.sberbankRole==='plaintiff'){
      if(c.result==='reversed'||c.result==='partial')return 'favorable';
      if(c.result==='upheld')return 'unfavorable';
    }else if(c.sberbankRole==='defendant'){
      if(c.result==='upheld')return 'favorable';
      if(c.result==='reversed'||c.result==='partial')return 'unfavorable';
    }
    return 'neutral';
  }
  // В кассации исход ведёт КАССАТОР: у дел, заведённых с карточки кассации
  // (discovery 7kas, дамп президиума — 04.09.2026), блока апелляции нет и
  // c.appellant пуст — берём кассатора из блока cassation.
  const app=(c.resultSource==='cassation'&&c.cassAppellant)
    ?(c.cassAppellantIsBank?'bank':'other')
    :c.appellant;
  if(!app)return 'neutral';
  // Жалоба не достигла цели — первоначальное решение устояло.
  // Для апеллянта это плохо, для противоположной стороны — хорошо.
  if(c.result==='returned'||c.result==='withdrawn'||c.result==='dismissed'||c.result==='unconsidered'){
    return app==='bank'?'unfavorable':'favorable';
  }
  if(app==='bank'){
    if(c.result==='reversed'||c.result==='partial')return 'favorable';
    if(c.result==='upheld')return 'unfavorable';
  }else if(app==='other'){
    if(c.result==='upheld')return 'favorable';
    if(c.result==='reversed'||c.result==='partial')return 'unfavorable';
  }
  return 'neutral';
}
function getResultBadgeClass(c){
  const f=getResultFavor(c);
  if(f==='favorable')return 'badge-favorable';
  if(f==='unfavorable')return 'badge-unfavorable';
  return 'badge-neutral-result';
}

/* ========== Init ========== */
function init(){
  // PWA-shortcut «Новые дела» и прямые ссылки. Общие статусы остаются в
  // #filter-status; старые bank-only ссылки мигрируют в отдельный
  // #filter-bank-control и сразу открывают нужный раздел.
  try{
    const params=new URLSearchParams(window.location.search);
    const f=params.get('filter');
    const sel=document.getElementById('filter-status');
    const bankCtl=document.getElementById('filter-bank-control');
    if(f&&bankCtl&&[...bankCtl.options].some(o=>o.value===f)&&f!=='all'){
      bankCtl.value=f;
      bankViewActive=true;
      bankFileExists=true;
    }else if(f&&sel&&[...sel.options].some(o=>o.value===f)){
      sel.value=f;
    }
    if(params.get('bank')==='1'){
      bankViewActive=true;
      bankFileExists=true;
    }
    if(params.get('mine')==='1'){
      filterMineActive=true;
      try{localStorage.setItem(FILTER_MINE_KEY,'true');}catch(_){}
    }
  }catch(_){}
  // Переключатель картотек рисуем сразу из персиста прошлых визитов —
  // HEAD-проба лишь актуализирует флаг фоном (офлайн она падает всегда).
  try{if(localStorage.getItem(BANK_EXISTS_KEY)==='1')bankFileExists=true;}catch(_){}
  // Deep-link ?bank=1 и legacy ?filter=writs: датасет грузим, не дожидаясь
  // HEAD-пробы. В режиме «Мои» он подгрузится отдельно, только если есть
  // composite-звёзды трека банка.
  if(bankViewActive)loadBankDataset().then(()=>applyFilters());
  loadCases(MAIN_JSON_URL);
  probeBankFile();
}
// Экраны взаимоисключающие. Каждая show*-функция снимает сторож белого
// экрана (__bootWatchdog из HTML): что-то показано — значит app.js жив.
function _clearBootWatchdog(){try{clearTimeout(window.__bootWatchdog);}catch(_){}}
function _showScreens(loading,nodata,app){
  document.getElementById('loading-screen').style.display=loading;
  const nd=document.getElementById('nodata-screen');
  if(nd)nd.style.display=nodata;
  document.getElementById('app').style.display=app;
  _clearBootWatchdog();
}
function showLoading(){_showScreens('','none','none');}
function showApp(){_showScreens('none','none','');}
// Экран «Нет сохранённых данных»: ни сеть, ни офлайн-кэш датасета не дали.
function showNoData(reason){
  const el=document.getElementById('nodata-reason');
  if(el)el.textContent=reason?('Причина: '+reason):'';
  _showScreens('none','','none');
}
function retryLoad(){loadCases(MAIN_JSON_URL);}
async function fetchWithTimeout(url,ms){
  const ctrl=new AbortController();
  const timer=setTimeout(()=>ctrl.abort(),ms);
  try{
    // Первая загрузка по старой закладке предшествует установке service worker.
    // Адрес окна, подписка и ключи избранного остаются прежними.
    if (window.location?.origin === 'https://selivanovas.github.io' && !navigator.serviceWorker?.controller) {
      const routes = new Map([['dashboard',['hmao','hmao']],['dashboard-ural',['ural','sverdlovsk_yanao']],
        ['dashboard-bashkortostan',['bashkortostan','bashkortostan']],['dashboard-tyumen',['tyumen','tyumen']]]);
      const target = new URL(url, window.location.href);
      const [,repo,folder,file,...rest] = target.pathname.split('/');
      const route = routes.get(repo);
      if (!route || target.origin !== window.location.origin || repo !== window.location.pathname.split('/')[1]
          || rest.length || folder !== 'data' || !/^(?:cases(?:_bank)?(?:_archive(?:_[0-9]{4})?)?(?:_events)?|last_digest(?:_context)?)\.json$/.test(file)) {
        throw Error('Неверный адрес данных территории');
      }
      const live = await fetch('https://api2-'+route[0]+'.delosud.ru/site/data/'+file,
        {signal:ctrl.signal, cache:'no-cache', mode:'cors', credentials:'omit', referrerPolicy:'no-referrer', redirect:'error'});
      if (!live.ok || live.headers.get('X-SberSud-Region') !== route[1]
          || !live.headers.get('Content-Type')?.includes('json')) throw Error('Нет актуального снимка территории');
      return live;
    }
    const r=await fetch(url,{signal:ctrl.signal,cache:'no-cache'});
    if(!r.ok)throw new Error('HTTP '+r.status);
    return r;
  }catch(e){
    if(e.name==='AbortError')throw new Error('Таймаут загрузки ('+Math.round(ms/1000)+'с)');
    throw e;
  }finally{
    clearTimeout(timer);
  }
}
// Прямое чтение Cache Storage из окна, минуя service worker. Страховка от
// трёх бед: (1) SW вернул синтетический 503 (сеть недоступна, а его
// cache.match промахнулся — например, запись когда-то упала по квоте);
// (2) SW ещё не контролирует страницу (первый визит до clients.claim) —
// fetch идёт мимо него и офлайн не работает вовсе; (3) SW redundant после
// неудачного install. До 15.08.2026 второго шанса не было: любая ошибка
// вела прямиком в демо-данные. Фолбэк на caches.match без имени — для
// устройств, ещё не переживших миграцию activate (данные в старом
// версионированном кэше); он безопасен: URL несёт путь территории, чужой
// кэш по нему не ответит. Всё в try/catch — window.caches в приватном
// режиме Safari кидает.
async function readJsonFromCache(url){
  if(!('caches' in window))return null;
  try{
    const abs=new URL(url,location.href).href;
    const cache=await caches.open(dataCacheName());
    let res=await cache.match(abs);
    if(!res)res=await caches.match(abs);
    if(!res||!res.ok)return null;
    return await res.json();
  }catch(_){return null;}
}
// Первый запуск с новой иконки может ещё не контролироваться service worker.
// Основной источник — публичный снимок ХМАО без внутренних очередей парсера.
// Резерв получает только имя одного из двух общедоступных файлов.
async function readHmaoStartCases(url) {
  const primary = new URL(url.replace('data/', 'data/start/'), location.href).href;
  const mirror = 'https://delosud.ru/hmao/' + url;
  const active = new AbortController();
  const isValid = data => data && Array.isArray(data.cases) &&
    (url !== MAIN_JSON_URL || data.region?.code === 'hmao');

  async function read(address) {
    const response = await fetch(address, {
      signal: active.signal, credentials: 'omit', referrerPolicy: 'no-referrer',
      cache: 'no-cache', redirect: 'error',
    });
    if (!response.ok) throw Error('HTTP ' + response.status);
    const data = await response.json();
    if (!isValid(data)) throw Error('Не удалось прочитать картотеку ХМАО.');
    return {data, address, headers:response.headers};
  }

  // Оба запроса имеют общий предел, включая чтение тела. Если VPS отвечает
  // медленно, он всё ещё может завершиться первым, пока подключается резерв.
  let openMirror;
  const mirrorGate = new Promise(resolve => { openMirror = resolve; });
  const delay = setTimeout(openMirror, 6000);
  const timeout = setTimeout(() => active.abort(), 60000);
  try {
    const preferred = read(primary).catch(error => { openMirror(); throw error; });
    const backup = mirrorGate.then(() => read(mirror));
    const {data, address, headers} = await Promise.any([preferred, backup]);
    if (address === mirror) {
      const local = await readJsonFromCache(primary);
      if (isValid(local) && Date.parse(local.updated_at) > Date.parse(data.updated_at)) {
        return {data:local, fromCache:true};
      }
    }
    // SW сам сохраняет основной ответ. На первом запуске и при чтении с
    // резерва окно сохраняет проверенную копию для следующего открытия.
    if (address === mirror || !navigator.serviceWorker?.controller) {
      const snapshot = {version:data.version, updated_at:data.updated_at, region:data.region, cases:data.cases};
      const cacheCopy = async () => {
        const cache = await caches.open(dataCacheName());
        const metadata = new Headers({'Content-Type':'application/json'});
        for (const key of ['ETag','Last-Modified']) {
          if (headers.has(key)) metadata.set(key, headers.get(key));
        }
        await cache.put(address, new Response(JSON.stringify(snapshot), {headers:metadata}));
      };
      cacheCopy().catch(() => {});
    }
    return {data, fromCache:false};
  } catch (_) {
    // Копия со старой полной загрузки тоже подходит после обновления программы.
    const copies = await Promise.all([primary, mirror, url].map(readJsonFromCache));
    const data = copies.filter(isValid).sort((a,b) => Date.parse(b.updated_at) - Date.parse(a.updated_at))[0];
    if (data) return {data, fromCache:true};
    throw Error('Не удалось загрузить дела ни с сайта ХМАО, ни с резервной копии. Нажмите «Повторить».');
  } finally {
    clearTimeout(delay);
    clearTimeout(timeout);
    active.abort();
  }
}

async function fetchJsonCases(url,timeoutMs){
  let data;
  try{
    if (window.location?.origin === 'https://delosud.ru' && window.location.pathname.startsWith('/hmao/')
        && (url === MAIN_JSON_URL || url === 'data/cases_archive.json')) {
      const snapshot = await readHmaoStartCases(url);
      data = snapshot.data;
      if (url === MAIN_JSON_URL) _dataFromCache = snapshot.fromCache;
    } else {
      const r=await fetchWithTimeout(url,timeoutMs||FETCH_TIMEOUT_MS);
      data=await r.json();
      _dataFromCache=false;
    }
  }catch(e){
    // Сеть не дала файл — поднимаем офлайн-снимок напрямую из Cache Storage.
    data=await readJsonFromCache(url);
    if(!data)throw e;
    _dataFromCache=true;
    console.info('Данные из офлайн-кэша:',url,'('+e.message+')');
  }
  // Пустой массив — нормальная новая картотека. Отсутствующее/повреждённое
  // поле cases — ошибка документа, а не разрешение показать ноль дел.
  if(!data||!Array.isArray(data.cases))throw new Error('Некорректный формат картотеки: ожидается массив cases');
  // Время ПРОГОНА, который произвёл файл. Единственный способ отличить
  // свежий снимок от вчерашнего: SW отдаёт data/*.json из кэша (см.
  // «Свежесть данных» ниже), а шапка до v127 писала «Обновлено: <сейчас>» —
  // то есть время рендера страницы, и вчерашние данные выглядели сегодняшними.
  const stamp=parseIsoUtc(data.updated_at);
  if(stamp)_dataUpdatedAt[url]=stamp;
  else delete _dataUpdatedAt[url];
  // Блок region пишет бэкенд только в основной cases.json (не в архив):
  // из него строятся подписи судов, ссылки апелляции/кассации и бейдж
  // региона в шапке.
  if(data.region){window.REGION_INFO=data.region;updateRegionBadge();}
  // archived_count несёт только активный файл bank-трека — счётчик архива
  // для bank-режима (см. bankArchivedMeta). Гард isBankListUrl обязателен:
  // иначе поле из чужого файла молча испортило бы счётчик.
  if(typeof data.archived_count==='number'&&isBankListUrl(url))bankArchivedMeta=data.archived_count;
  const cases=data.cases||[];
  return cases.map(j=>jsonToCase(j)).filter(c=>c.caseNumber);
}
async function loadCases(url,opts){
  // quiet — фоновое обновление по сигналу SW: экран загрузки не показываем,
  // данные и так придут из уже обновлённого кэша, мгновенно.
  if(!(opts&&opts.quiet))showLoading();
  const btn=document.getElementById('st-item-refresh');
  if(btn)btn.classList.add('is-loading');
  try{
    // JSON mode: cases.json + optional archive
    const archUrl=url.replace('cases.json','cases_archive.json');
    const [mainRes,archiveRes]=await Promise.all([
      fetchJsonCases(url).then(v=>({ok:true,v}),e=>({ok:false,e})),
      fetchJsonCases(archUrl).then(v=>({ok:true,v}),e=>({ok:false,e})),
    ]);
    if(!mainRes.ok)throw mainRes.e;
    const main=mainRes.v;
    let archive=[];
    if(archiveRes.ok)archive=archiveRes.v;
    else console.info('Архивный JSON не загружен:',archiveRes.e.message);
    const seen=new Set(main.map(c=>c.caseNumber));
    const archiveOnly=archive.filter(c=>!seen.has(c.caseNumber));
    // Дела из архивного файла всегда считаем архивными, даже если парсер
    // не успел проставить status=decided (например, ручной перенос).
    archiveOnly.forEach(c=>{if(c.computed)c.computed.archived=true;});
    allCases=main.concat(archiveOnly);
    _lastDataLoadAt=Date.now(); // якорь автообновления при возврате во вкладку
    showApp();hideError();renderAll();
  }catch(e){
    console.warn('Ошибка загрузки:',e.message);
    if(allCases.length){
      // Повторное/фоновое обновление уже показанного датасета — приложение
      // не разбираем, баннер поверх живых данных.
      showApp();showError('Не удалось обновить данные ('+e.message+'). Показан сохранённый снимок.');renderAll();
    }else{
      showNoData(e.message);
    }
  }finally{
    document.getElementById('loading-screen').style.display='none';
    if(btn)btn.classList.remove('is-loading');
  }
}
function refreshData(){
  loadLastDigest();
  loadCases(MAIN_JSON_URL);
  reloadBankDataset();
}
// Bank-датасет обновляем до достигнутого уровня ленивой цепочки: список
// (+архив, если уже открывали). События сбрасываются и перечитаются при
// следующем открытии drawer — иначе кнопка «Обновить» показывала бы
// вчерашний датасет до перезагрузки страницы.
function reloadBankDataset(){
  if(!bankLoaded)return null;
  const hadArchive=bankArchiveLoaded;
  bankLoaded=false;bankArchiveLoaded=false;
  _bankEventsState.active={loaded:false,loading:null};
  _bankEventsState.archive={loaded:false,loading:null};
  return loadBankDataset()
    .then(()=>hadArchive?ensureBankArchive():null)
    .then(()=>applyFilters());
}

/* ========== Свежесть данных (сигнал service worker'а) ========== */
// SW отдаёт data/*.json по stale-while-revalidate: кэш мгновенно, сеть — в
// фоне «на следующий раз». Поэтому утром после прогона страница показывала
// снимок ПРЕДЫДУЩЕГО дня, а блок дайджеста рядом — сегодняшний (он идёт
// network-first). Так дело 2-592/2025 (03.08.2026) висело в активных, хотя
// прогон в тот же час увёл его в архив трека.
// Теперь SW, обновив кэш, шлёт 'data-updated' — здесь мы перечитываем
// затронутый датасет: повторный fetch попадает в уже свежий кэш, то есть
// проходит мгновенно и без сети. Network-first в SW не годится:
// cases.json 2 МБ, cases_bank.json 1.4 МБ — первый экран встал бы на
// мобильной сети.
// Проход ТИХИЙ (03.09.2026, решение юриста): тост «Данные обновлены» срабатывал
// на каждый утренний заход (данные меняются каждые 30 мин с 06:00, а возврат во
// вкладку сам дёргает загрузку) и двоился по файлам. Свежесть видна по штампу
// «Данные от: …» в шапке — второго сигнала не нужно.
const _dataUpdatedAt={};              // url файла → Date его updated_at
let _pendingDataUrls=null;            // Set url'ов, ждущих перерисовки
let _dataRefreshTimer=null;
let _dataRefreshInFlight=null;        // promise идущего прохода (гард наложения)
// Пачка файлов одного прогона = 1 проход. Было 400 мс: на мобильной сети
// cases.json (2 МБ) и cases_archive/cases_bank докачиваются с разницей больше,
// и каждый поздний файл запускал отдельный проход (03.09.2026: два тоста подряд).
const DATA_REFRESH_DEBOUNCE_MS=1500;

function parseIsoUtc(s){
  // Python на UTC-раннере пишет updated_at без «Z» (naive ISO). Без явного
  // суффикса браузер прочитал бы его как ЛОКАЛЬНОЕ время и показал прогон
  // на пять часов раньше (ХМАО = UTC+5). Тот же приём — parseIso в админке.
  if(!s)return null;
  const iso=/[zZ]|[+-]\d{2}:?\d{2}$/.test(s)?s:s+'Z';
  const d=new Date(iso);
  return isNaN(d.getTime())?null:d;
}

// Штамп прогона для шапки. Основной cases.json — эталон: оба файла пишет один
// прогон, а картотека банка грузится лениво (в момент рендера шапки её штампа
// может ещё не быть). Фолбэк на bank — для территории, где вход сразу в
// картотеку банка (?bank=1) и cases.json не отдался.
function currentDataStamp(){
  return _dataUpdatedAt[MAIN_JSON_URL]||_dataUpdatedAt[bankJsonUrl()]||null;
}

function dataFileKind(url){
  const name=String(url||'').split('?')[0].split('/').pop();
  if(name==='cases.json'||name==='cases_archive.json')return 'main';
  if(name.startsWith('cases_bank'))return 'bank';
  return '';
}

// Мету архива bank-трека (archived_count) несёт ТОЛЬКО активный список
// cases_bank.json. Гард по basename: без него это поле из любого другого
// data-файла молча перезаписало бы счётчик архива банка (bankArchivedMeta).
function isBankListUrl(url){
  return String(url||'').split('?')[0].split('/').pop()==='cases_bank.json';
}

function onDataUpdated(url){
  const kind=dataFileKind(url);
  if(!kind)return;
  (_pendingDataUrls||(_pendingDataUrls=new Set())).add(kind);
  clearTimeout(_dataRefreshTimer);
  _dataRefreshTimer=setTimeout(applyPendingDataRefresh,DATA_REFRESH_DEBOUNCE_MS);
}

// Перерисовка на открытом drawer/шторке фильтров/beacon'е выдернула бы
// содержимое из-под пальца — ждём закрытия (оно и позовёт нас снова).
function uiBusyForRefresh(){
  if(activeCaseNumber)return true;
  const sheet=document.getElementById('filters-sheet');
  if(sheet&&sheet.classList.contains('open'))return true;
  // Шторка связывания устройств: юрист читает/вводит код — не дёргаем DOM.
  const syncSheet=document.getElementById('sync-sheet');
  if(syncSheet&&syncSheet.classList.contains('open'))return true;
  // Анонс «Что нового» открыт — фоновая перерисовка подождёт.
  const wnSheet=document.getElementById('whatsnew-sheet');
  if(wnSheet&&wnSheet.classList.contains('open'))return true;
  // Шторка «Настройки» (03.09.2026): те же правила, что у синка.
  const stSheet=document.getElementById('settings-sheet');
  if(stSheet&&stSheet.classList.contains('open'))return true;
  return document.body.classList.contains('beacon-open');
}

function applyPendingDataRefresh(){
  if(!_pendingDataUrls||!_pendingDataUrls.size)return;
  if(uiBusyForRefresh())return;   // не теряем: набор ждёт закрытия оверлея
  if(_dataRefreshInFlight)return; // проход уже идёт: набор копится, хвост дочитаем после
  const kinds=_pendingDataUrls;
  _pendingDataUrls=null;
  const jobs=[];
  if(kinds.has('main'))jobs.push(loadCases(MAIN_JSON_URL,{quiet:true}));
  if(kinds.has('bank')){const p=reloadBankDataset();if(p)jobs.push(p);}
  if(!jobs.length)return;
  _dataRefreshInFlight=Promise.all(jobs)
    .catch(e=>console.warn('Фоновое обновление данных не удалось:',e))
    .then(()=>{
      _dataRefreshInFlight=null;
      // Файл, доехавший во время прохода, ещё не перечитан — один хвостовой проход.
      applyPendingDataRefresh();
    });
}

// ── Трек «Иски банка» (банк — истец): ленивый датасет ────────────────────────
function bankJsonUrl(){return 'data/cases_bank.json';}
// Композитный ключ дела «домен|номер» — номера не уникальны между судами
// (зеркало case_court_key из linking.py и ключа cases_bank_events.json).
function bankCaseKey(c){
  const dom=((c._fi&&c._fi.court_domain)||'').trim();
  return dom+'|'+(c.caseNumber||'');
}
async function probeBankFile(){
  // HEAD-проба существования файла: чип показываем только территориям, где
  // пилот уже импортирован. Итог персистится (BANK_EXISTS_KEY): офлайн HEAD
  // всегда падает (SW обрабатывает только GET), и без персиста переключатель
  // не показался бы даже при закэшированном SWR датасете.
  const url=bankJsonUrl();
  if(!url)return;
  try{
    // HEAD идёт МИМО SW (тот перехватывает только GET) — офлайн такой запрос
    // висел до таймаута ОС. AbortController здесь безопасен: это не навигация.
    const ctrl=new AbortController();
    const timer=setTimeout(()=>ctrl.abort(),5000);
    let r;
    try{r=await fetch(url,{method:'HEAD',cache:'no-cache',signal:ctrl.signal});}
    finally{clearTimeout(timer);}
    if(r.ok){bankFileExists=true;}
    else if(r.status===404&&!bankViewActive&&!bankLoaded){bankFileExists=false;}
    try{localStorage.setItem(BANK_EXISTS_KEY,bankFileExists?'1':'0');}catch(_){}
  }catch(_){/* сеть недоступна — верим персисту */}
  renderDatasetSwitch();
}
async function loadBankDataset(){
  // Дедуп параллельных вызовов: deep-link ?bank=1, клик по сегменту и
  // автоподгрузка «★ Мои» могут стартовать одновременно.
  if(bankLoaded)return;
  if(bankListLoading)return bankListLoading;
  bankListLoading=(async()=>{
    try{
      bankCases=await fetchJsonCases(bankJsonUrl(),FETCH_TIMEOUT_HEAVY_MS);
      bankCases.forEach(c=>{c._bankTrack=true;});
      updateNewCases(bankCases,true);
      bankLoaded=true;
      bankFileExists=true;
      try{localStorage.setItem(BANK_EXISTS_KEY,'1');}catch(_){}
      // Карта канонов пополняется bank-делами: composite-звёзды и mine-дайджест
      // резолвят номера трека только через неё.
      try{buildWatchCanonMap();}catch(_){}
      // Дайджест мог отрендериться раньше — оживляем ссылки на bank-номера.
      if(typeof enhanceDigestCaseLinks==='function')enhanceDigestCaseLinks();
    }catch(e){
      console.warn('Иски банка: датасет не загрузился:',e.message);
      // В «Моих» bankViewActive хранит раздел, в который вернёмся; ошибка
      // фоновой догрузки не должна сама переключать этот выбор.
      if(!mineModeOn())bankViewActive=false;
      showError('Не удалось загрузить иски банка ('+e.message+')');
    }finally{
      bankListLoading=null;
    }
  })();
  return bankListLoading;
}
// Горячий архив трека — лениво, при первом клике на чип «Архив» в bank-режиме
// (при обороте ~1000 дел/год архив тяжелее активного файла, тянуть его на
// каждый вход в картотеку расточительно).
async function ensureBankArchive(){
  if(bankArchiveLoaded)return;
  if(bankArchiveLoading)return bankArchiveLoading;
  bankArchiveLoading=(async()=>{
    try{
      const archUrl=bankJsonUrl().replace('cases_bank.json','cases_bank_archive.json');
      const arch=await fetchJsonCases(archUrl,FETCH_TIMEOUT_HEAVY_MS).catch(e=>{
        // 404 = архива ещё нет (молодой пилот) — не ошибка.
        console.info('Архив исков банка не загружен:',e.message);
        return [];
      });
      // Архивность в bank-режиме определяет ТОЛЬКО файл-источник: у трека свои
      // окна (ожидание ИЛ дольше фронтовых ARCHIVE_DAYS=60), давно решённое
      // дело из активного файла прятать как «архив» нельзя — оно ждёт лист.
      arch.forEach(c=>{if(c.computed)c.computed.archived=true;c._bankArchived=true;c._bankTrack=true;});
      const seen=new Set(bankCases.map(bankCaseKey));
      bankCases=bankCases.concat(arch.filter(c=>!seen.has(bankCaseKey(c))));
      bankArchiveLoaded=true;
      try{buildWatchCanonMap();}catch(_){}
    }finally{
      bankArchiveLoading=null;
    }
  })();
  return bankArchiveLoading;
}
// События (хроника) трека — лениво, при первом открытии drawer bank-дела:
// events — ~64% веса записи, а нужны только хронологии drawer'а. Один fetch
// раздаёт события всем делам датасета (активным или архивным — свой файл).
// Совместимость: запись со старым монолитным форматом уже несёт events
// inline — для неё fetch не нужен и её события не перетираются.
async function ensureBankEvents(c){
  const kind=c&&c._bankArchived?'archive':'active';
  const st=_bankEventsState[kind];
  if(st.loaded)return;
  if(st.loading)return st.loading;
  st.loading=(async()=>{
    try{
      const file=kind==='archive'?'cases_bank_archive_events.json':'cases_bank_events.json';
      const url=bankJsonUrl().replace('cases_bank.json',file);
      const r=await fetchWithTimeout(url,FETCH_TIMEOUT_HEAVY_MS);
      const data=await r.json();
      applyBankEvents((data&&data.events)||{},kind);
      st.loaded=true;
    }catch(e){
      console.info('События исков банка не загружены:',e.message);
    }finally{
      st.loading=null;
    }
  })();
  return st.loading;
}
function applyBankEvents(map,kind){
  bankCases.forEach(c=>{
    if((kind==='archive')!==!!c._bankArchived)return;
    const fi=c._fi;
    if(!fi)return;
    if(Array.isArray(fi.events)&&fi.events.length)return; // inline из монолита
    const dom=(fi.court_domain||'').trim();
    const ev=map[dom+'|'+(c.rawId||c.caseNumber)]
      ||map[dom+'|'+c.caseNumber]
      ||map[dom+'|'+(c.fiCaseNumber||'')];
    if(ev)fi.events=ev;
  });
}
// События дела ещё не подгружены? (для спиннера в хронологии drawer'а)
function bankEventsPending(c){
  if(!c||!c._bankTrack)return false;
  if(c._fi&&Array.isArray(c._fi.events)&&c._fi.events.length)return false;
  return !_bankEventsState[c._bankArchived?'archive':'active'].loaded;
}
async function setDatasetView(v){
  if(!['main','bank','mine'].includes(v))return;
  const same=activeScope()===v;
  filterMineActive=v==='mine';
  if(v!=='mine')bankViewActive=v==='bank';
  try{localStorage.setItem(FILTER_MINE_KEY,filterMineActive?'true':'false');}catch(_){}

  // Активный сегмент загорается сразу, не после тяжёлого fetch bank-списка.
  renderDatasetSwitch();
  if(v==='mine'){
    // Сначала показываем уже доступные звёзды, затем без блокировки интерфейса
    // дополняем набор активными и архивными делами банка.
    populateFilterOptions();
    applyFilters();
    if(digestLoaded)setDigestView('mine');
    if(watchlistHasBankEntries()){
      if(!bankLoaded)await loadBankDataset();
      if(bankLoaded&&!bankArchiveLoaded)await ensureBankArchive();
      populateFilterOptions();
      applyFilters();
    }
    return;
  }
  if(v==='bank'&&!bankLoaded)await loadBankDataset();
  // Категории у областей разные — пересобрать выпадашку под выбранную.
  populateFilterOptions();
  applyFilters();
  if(digestLoaded)setDigestView('general');
  if(same)renderDatasetSwitch();
}
window.setDatasetView=setDatasetView;
function syncMobileMineButton(){
  const btn=document.getElementById('toolbar-mine-btn');
  if(!btn)return;
  const on=activeScope()==='mine';
  btn.hidden=watchlist.size===0;
  btn.classList.toggle('active',on);
  btn.setAttribute('aria-pressed',on?'true':'false');
  btn.setAttribute('title',on?'Вернуться к предыдущему разделу':'Показать мои дела');
}
// Верхний переключатель областей «Основные | Иски банка | ★ Мои».
// «Мои» всегда видимы, даже при нуле: это самостоятельный раздел с понятным
// empty-state, а не фильтр, который появляется после первой звезды.
function scopeMineIcon(){
  return '<svg class="scope-nav-icon" viewBox="0 0 24 24" aria-hidden="true"><path d="m12 3 2.8 5.7 6.2.9-4.5 4.4 1.1 6.2-5.6-3-5.6 3 1.1-6.2-4.5-4.4 6.2-.9L12 3Z"></path></svg>';
}
// Пилюля «★ Мои» в шапках дайджеста и «Ближайших заседаний» (решение юриста
// 17.08.2026): без неё выбранный раздел виден только по чипу вверху, а обе
// карточки молчат, чей это список — свой или общий. Значок — тот же SVG, что
// в чипе раздела: эмодзи и «★» в бейджах рисуются системным цветным шрифтом
// мимо палитры и в тёмной теме выпадают пятном.
function mineScopePillHtml(){
  return `<span class="mine-scope-pill">${scopeMineIcon()}Мои</span>`;
}
function renderDatasetSwitch(){
  syncMobileMineButton();
  const box=document.getElementById('dataset-switch');
  if(!box)return;
  const bar=document.getElementById('list-bar');
  if(bar)bar.classList.add('is-sticky');
  box.hidden=false;
  const scope=activeScope();
  // Счётчики картотек — активные дела. Bank: после ленивой догрузки
  // архива bankCases прирастает архивными, и число прыгало бы 493→517.
  // «Мои» считают все найденные звёзды, включая архив: сохранённое дело не
  // должно исчезать из бейджа только из-за смены жизненного цикла.
  const bankCount=bankLoaded
    ?`<span class="chip-count">${bankCases.filter(c=>!c._bankArchived).length}</span>`
    :(bankFileExists?'<span class="chip-count">…</span>':'');
  const mainCount=`<span class="chip-count">${allCases.filter(c=>!caseArchived(c)).length}</span>`;
  // До входа в «Мои» bank-список может быть ещё не загружен; размер самого
  // watchlist уже известен и не занижает бейдж composite-звёзд.
  const mineCount=`<span class="chip-count">${watchlist.size}</span>`;
  const bankButton=(bankFileExists||bankLoaded||scope==='bank')
    ?`<button class="seg-btn ${scope==='bank'?'active':''}" aria-pressed="${scope==='bank'?'true':'false'}" onclick="setDatasetView('bank')"><span>Иски банка</span>${bankCount}</button>`:'';
  box.innerHTML=`<div class="seg-ctrl scope-switch" role="group" aria-label="Раздел дел">
    <button class="seg-btn ${scope==='main'?'active':''}" aria-pressed="${scope==='main'?'true':'false'}" onclick="setDatasetView('main')"><span>Основные</span>${mainCount}</button>
    ${bankButton}
    <button class="seg-btn scope-mine-btn ${scope==='mine'?'active':''}" aria-pressed="${scope==='mine'?'true':'false'}" onclick="setDatasetView('mine')">${scopeMineIcon()}<span>Мои</span>${mineCount}</button>
  </div>`;
}
function showError(m){const e=document.getElementById('error-banner');e.style.display='';e.textContent='';const s=document.createElement('strong');s.textContent='Ошибка: ';e.appendChild(s);e.appendChild(document.createTextNode(m));}
function hideError(){document.getElementById('error-banner').style.display='none';}

/* ========== Toast-уведомления ========== */
// Лёгкая замена блокирующих alert(): неблокирующая плашка с авто-скрытием.
// Контейнер создаётся лениво при первом вызове, aria-live="polite" — чтобы
// скринридеры озвучивали сообщения без перехвата фокуса.
let _toastContainer=null;
function showToast(msg,opts){
  const {type='info',duration=4000}=opts||{};
  if(!_toastContainer){
    _toastContainer=document.createElement('div');
    _toastContainer.className='toast-container';
    _toastContainer.setAttribute('aria-live','polite');
    document.body.appendChild(_toastContainer);
  }
  const t=document.createElement('div');
  t.className='toast toast-'+type;
  t.textContent=msg; // textContent — защита от HTML-инъекций
  _toastContainer.appendChild(t);
  requestAnimationFrame(()=>t.classList.add('show'));
  setTimeout(()=>{t.classList.remove('show');setTimeout(()=>t.remove(),250);},duration);
}

/* ========== Render All ========== */
function renderAll(){
  // Канонизация watchlist: пересобираем карту алиасов по свежим данным и
  // приводим сохранённые номера к канону bare(id) — звезда переживает смену
  // номера дела (переход стадии, скобка-двойник, промоушен М→2).
  // Идемпотентно: повторный вызов ничего не делает.
  try{buildWatchCanonMap();canonicalizeWatchlistSet();}catch(_){}
  updateNewCases(allCases);
  archivedCount=allCases.filter(c=>isArchived(c)).length;

  populateFilterOptions();
  // renderStats/renderAnalytics вызываются внутри applyFilters (они зависят
  // от активного датасета и mine-режима) — отдельные вызовы не нужны.
  applyFilters();renderMeta();
  // На случай, если дайджест отрендерился раньше, чем загрузились дела —
  // делаем номера дел кликабельными именно сейчас (идемпотентно).
  if (typeof enhanceDigestCaseLinks === 'function') enhanceDigestCaseLinks();
  localStorage.setItem(LAST_VISIT_KEY,new Date().toISOString());
}

function isArchived(c){
  // Используем предвычисленный флаг, если он есть (у всех дел после jsonToCase).
  if(c.computed)return c.computed.archived;
  if(c.status!=='decided'&&c.status!=='returned')return false;
  if(c.stage==='cassation_watch'||c.stage==='cassation_pending'||c.stage==='awaiting_appeal'||c.stage==='cassation'||c.stage==='awaiting_relink')return false;
  if(currentComplaintBlocksArchive(c))return false;
  if(c.status==='decided'&&c.stage==='first_instance'&&c._fi)return fiAppealWindowPassed(c._fi);
  const decisionDate=c.lastEventDate||c.dateReceived;
  if(!decisionDate)return false;
  const d=new Date(decisionDate);if(isNaN(d))return false;
  return(Date.now()-d.getTime())/(1000*60*60*24)>ARCHIVE_DAYS;
}
function updateNewCases(cases,bank=false){
  const storageKey=bank?KNOWN_BANK_CASES_KEY:KNOWN_CASES_KEY;
  // Ленивый архив банка не является поступлением новых исков.
  const currentKeys=cases.filter(c=>!bank||!c._bankArchived)
    .map(c=>bank?bankCaseKey(c):c.caseNumber);
  if(!knownCaseBaselines.has(storageKey)){
    let saved=null;
    try{saved=JSON.parse(localStorage.getItem(storageKey));}catch(_){}
    // Первый вход задаёт исходный список, не объявляя всю картотеку новой.
    // Сохранённый пустой список — уже известный снимок, а не первый вход.
    knownCaseBaselines.set(storageKey,new Set(Array.isArray(saved)?saved:currentKeys));
  }
  const baseline=knownCaseBaselines.get(storageKey);
  const fresh=new Set(currentKeys.filter(key=>!baseline.has(key)));
  if(bank)newBankCaseKeys=fresh;
  else newCaseNumbers=fresh;
  try{localStorage.setItem(storageKey,JSON.stringify(currentKeys));}catch(_){}
}
function isNewCase(c){
  return c._bankTrack?!c._bankArchived&&newBankCaseKeys.has(bankCaseKey(c))
    :newCaseNumbers.has(c.caseNumber);
}
function renderNewCasesBanner(){
  const banner=document.getElementById('new-cases-banner');
  const n=countCasesByStatus('new');
  banner.style.display=n&&!dismissedNewBanners.has(activeScope())?'':'none';
  const word=n%10===1&&n%100!==11?'новое дело'
    :n%10>=2&&n%10<=4&&(n%100<12||n%100>14)?'новых дела':'новых дел';
  document.getElementById('new-cases-text').innerHTML=`<strong>${n} ${word}</strong> с последнего визита`;
}

/* ========== Populate dynamic filter options ========== */
function populateFilterOptions(){
  // Категории — из активного датасета: у исков банка свой набор категорий,
  // выпадашка основной картотеки для них бесполезна (и наоборот).
  const cats=new Set();
  scopedDataset().forEach(c=>{if(c.category)cats.add(c.category);});
  const catSel=document.getElementById('filter-category');
  const catVal=catSel.value;
  catSel.innerHTML='<option value="all">Все категории</option>'+[...cats].sort().map(c=>`<option value="${escHtml(c)}">${escHtml(c)}</option>`).join('');
  // Текущее значение могло исчезнуть при смене картотеки → «Все категории».
  catSel.value=cats.has(catVal)||catVal==='all'?catVal:'all';
  // Суды — тем же паттерном: только суды с делами активного датасета (весь
  // реестр REGION_INFO.fi_courts не выводим — на Урале это 46 пустых пунктов).
  const courts=courtFilterEntries(scopedDataset());
  const courtSel=document.getElementById('filter-court');
  if(courtSel){
    const courtVal=courtSel.value;
    courtSel.innerHTML='<option value="all">Все суды</option>'
      +courts.map(e=>`<option value="${escHtml(e.key)}" title="${escHtml(e.label)}">${escHtml(e.short)} (${e.count})</option>`).join('');
    courtSel.value=courts.some(e=>e.key===courtVal)||courtVal==='all'?courtVal:'all';
  }
}

/* ========== Stats ========== */
// Активация div-«кнопок» (stat-card, mobile-card, upcoming-item) с клавиатуры:
// Enter/Space → click. Проверка event.target===this — чтобы нажатия на
// вложенных настоящих кнопках (звезда ★) не всплывали на контейнер.
const KBD_ACT=`onkeydown="if((event.key==='Enter'||event.key===' ')&&event.target===this){event.preventDefault();this.click();}"`;
// KPI основной картотеки по произвольному списку дел. Чистая функция —
// гоняется node-тестом (test_frontend_bridges.py).
function mainKpiCounts(list){
  const active=list.filter(c=>c.status==='active').length;
  const won=list.filter(c=>getResultFavor(c)==='favorable').length;
  const lost=list.filter(c=>getResultFavor(c)==='unfavorable').length;
  const meaningful=won+lost;
  const winRate=meaningful>0?Math.round(won/meaningful*100):0;
  const weekAgoIso=new Date(Date.now()-7*24*60*60*1000).toISOString().slice(0,10);
  const freshActs=list.filter(c=>c.hasPublishedActs&&(c.actDate&&c.actDate>=weekAgoIso||c.lastEventDate&&c.lastEventDate>=weekAgoIso)).length;
  return {active,won,lost,meaningful,winRate,freshActs};
}
function renderStats(){
  if(bankViewActive&&!mineModeOn()){renderBankStats();return;}
  // «Мои» — только отмеченные звёздой дела обеих картотек. Новые без звезды
  // больше не подмешиваются: раздел предсказуем и совпадает с watchlist.
  const src=mineModeOn()?scopedDataset():allCases;
  const {active,won:w,lost,meaningful,winRate,freshActs}=mainKpiCounts(src);

  document.getElementById('stats-primary').innerHTML=`
    <div class="stat-card clickable" data-accent="gold" role="button" tabindex="0" ${KBD_ACT} onclick="setStatusFilter('active')"><div class="stat-value">${active}</div><div class="stat-label">В производстве</div></div>
    <div class="stat-card" data-accent="green">
      <div class="stat-value">${w} <span class="stat-of-total">из ${meaningful}</span></div>
      <div class="stat-label">В пользу банка${meaningful>0?` · ${winRate}%`:''}</div>
      ${meaningful>0?`<div class="stat-progress"><div class="stat-progress-fill" style="width:${winRate}%"></div></div>`:`<div class="stat-no-appeal-data">Нет данных</div>`}
    </div>
    <div class="stat-card clickable" data-accent="red" role="button" tabindex="0" ${KBD_ACT} onclick="setStatusFilter('lost')">
      <div class="stat-value">${lost}</div>
      <div class="stat-label">Проиграно по существу</div>
    </div>
    <div class="stat-card" data-accent="blue"><div class="stat-value">${freshActs}</div><div class="stat-label">Новые акты · 7 дней</div></div>`;

  document.getElementById('stats-secondary').innerHTML='';

  // Mobile summary
  document.getElementById('stats-mobile-summary').innerHTML=`<div class="sms-row"><div class="sms-items"><span class="sms-item"><strong>${active}</strong> в произв.</span><span class="sms-item"><strong>${w}</strong>/${meaningful} ✓</span><span class="sms-item"><strong>${lost}</strong> проигр.</span><span class="sms-item"><strong>${freshActs}</strong> акт. 7д</span></div><span class="sms-chevron">▼</span></div>`;
}

// KPI картотеки «Иски банка»: фокус трека — исполнительные листы.
// «С ИЛ» — активные дела с листом на исполнение; «Ждут ИЛ» — решено, листа
// на исполнение ещё нет (главный операционный сигнал юристу).
function renderBankStats(){
  const act=bankCases.filter(c=>!caseArchived(c));
  const inWork=act.filter(c=>c.status==='active').length;
  const decided=act.filter(c=>c.status==='decided'||c.status==='returned').length;
  const withWrit=act.filter(c=>hasEnforcementWrit(c)).length;
  const awaitingWrit=act.filter(awaitsWrit).length;
  document.getElementById('stats-primary').innerHTML=`
    <div class="stat-card clickable" data-accent="gold" role="button" tabindex="0" ${KBD_ACT} onclick="setStatusFilter('active')"><div class="stat-value">${inWork}</div><div class="stat-label">В производстве</div></div>
    <div class="stat-card clickable" data-accent="blue" role="button" tabindex="0" ${KBD_ACT} onclick="setStatusFilter('decided')"><div class="stat-value">${decided}</div><div class="stat-label">Решено</div></div>
    <div class="stat-card clickable" data-accent="green" role="button" tabindex="0" ${KBD_ACT} onclick="setBankControlFilter('writs')"><div class="stat-value">${withWrit}</div><div class="stat-label">🧾 С ИЛ</div></div>
    <div class="stat-card clickable" data-accent="red" role="button" tabindex="0" ${KBD_ACT} onclick="setBankControlFilter('awaiting_writ')"><div class="stat-value">${awaitingWrit}</div><div class="stat-label">Ждут ИЛ</div></div>`;
  document.getElementById('stats-secondary').innerHTML='';
  document.getElementById('stats-mobile-summary').innerHTML=`<div class="sms-row"><div class="sms-items"><span class="sms-item"><strong>${inWork}</strong> в произв.</span><span class="sms-item"><strong>${decided}</strong> решено</span><span class="sms-item"><strong>${withWrit}</strong> 🧾 ИЛ</span><span class="sms-item"><strong>${awaitingWrit}</strong> ждут ИЛ</span></div><span class="sms-chevron">▼</span></div>`;
}
function toggleMobileStats(){
  const el=document.getElementById('stats-mobile-summary');
  const sp=document.getElementById('stats-primary');
  el.classList.toggle('expanded');
  sp.classList.toggle('mobile-visible');
}
function toggleUpcoming(){
  const list=document.querySelector('.upcoming-list')||document.querySelector('.upcoming-empty');
  const card=document.querySelector('#analytics-row .analytics-card');
  if(!list||!card)return;
  list.classList.toggle('collapsed');
  const collapsed=list.classList.contains('collapsed');
  card.classList.toggle('upcoming-collapsed', collapsed);
  try{localStorage.setItem(UPCOMING_COLLAPSED_KEY,collapsed?'true':'false');}catch(_){}
}

/* ========== Analytics ========== */
function renderAnalytics(){

  // Upcoming hearings — group by date (Сегодня/Завтра/На неделе/Позже),
  // balance first-instance and appellate cases so neither gets drowned.

  // Источник — активный датасет: основная картотека / иски банка / «★ Мои»
  // (объединённый: заседания по звёздам обеих картотек).
  let allUpcoming=scopedDataset()
    .filter(c=>c.status==='active'&&c.nextDate&&(c.nextDateLabel==='Заседание'||c.nextDateLabel==='Отложено до'||c.nextDateLabel==='Рассмотрение'))
    .map(c=>{
      const timezone=hearingTimezone(c);
      const hearingDate=new Date(hearingUtcMs(c.nextDate,c.hearingTime,timezone));
      return{...c,hearingDate,hearingDays:dayDiff(c.nextDate,timezone)};
    })
    .filter(c=>!isNaN(c.hearingDate)&&c.hearingDays>=0)
    .sort((a,b)=>a.hearingDate-b.hearingDate);

  // В «Моих» scopedDataset уже оставил только watchlist обеих картотек.
  const mineMode = mineModeOn();

  // Take up to 10 of each stage, then merge by date — cap at 12 total.
  // Кассац. дела учитываем наряду с FI/Ап.: у 7kas есть hearing_date,
  // юристу важно видеть касс. заседания так же, как FI/Ап.
  const fiSlice=allUpcoming.filter(c=>c.stage==='first_instance').slice(0,10);
  const apSlice=allUpcoming.filter(c=>c.stage==='appeal').slice(0,10);
  const csSlice=allUpcoming.filter(c=>c.stage==='cassation').slice(0,10);
  const shownCases=[...fiSlice,...apSlice,...csSlice].sort((a,b)=>a.hearingDate-b.hearingDate).slice(0,12);

  const groups={today:[],tomorrow:[],week:[],later:[]};
  shownCases.forEach(c=>{
    if(c.hearingDays===0)groups.today.push(c);
    else if(c.hearingDays===1)groups.tomorrow.push(c);
    else if(c.hearingDays<7)groups.week.push(c);
    else groups.later.push(c);
  });
  const groupMeta=[
    {key:'today',label:'Сегодня',cls:'up-group-today'},
    {key:'tomorrow',label:'Завтра',cls:'up-group-tomorrow'},
    {key:'week',label:'На неделе',cls:'up-group-week'},
    {key:'later',label:'Позже',cls:'up-group-later'}
  ];

  // Chevron — тот же SVG, что в шапке дайджеста (.digest-toggle), для
  // визуального единства. Поворот на 180° по классу .upcoming-collapsed
  // на карточке (см. toggleUpcoming).
  const chevronHtml=`<button class="card-chevron-btn" id="upcoming-chevron" type="button" aria-label="Свернуть/развернуть" onclick="event.stopPropagation();toggleUpcoming();"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><polyline points="6 9 12 15 18 9"/></svg></button>`;
  const upTitle=(bankViewActive&&!mineMode)?'Ближайшие заседания · иски банка':'Ближайшие заседания';
  // В «Моих» подпись раздела — пилюлей, а не хвостом «· мои дела»: заголовок
  // и так длинный, а пилюля видна краем глаза. Chevron не съедет — у него
  // margin-left:auto.
  const upMinePill=mineMode?mineScopePillHtml():'';
  // Свёрнутость восстанавливаем классами прямо в разметке (не после вставки
  // innerHTML): состояние переживает полный пересбор #analytics-row. Класс
  // нужен ОБЕИМ веткам (list и empty) — toggleUpcoming работает с любой.
  const upCollapsed=upcomingCollapsed();
  let upHtml=`<div class="analytics-card${upCollapsed?' upcoming-collapsed':''}"><div class="analytics-title up-title" onclick="toggleUpcoming()"><span class="up-title-label">${upTitle}</span>${upMinePill}${chevronHtml}</div>`;

  if(shownCases.length===0){
    const emptyText=mineMode?'По твоим делам ближайших заседаний нет':'Нет предстоящих заседаний';
    upHtml+=`<div class="upcoming-empty${upCollapsed?' collapsed':''}">${emptyText}</div>`;
  }else{
    upHtml+='<div class="upcoming-list'+(upCollapsed?' collapsed':'')+'">';
    groupMeta.forEach(g=>{
      const items=groups[g.key];
      if(!items.length)return;
      upHtml+=`<div class="up-group ${g.cls}"><div class="up-group-head">${g.label}<span class="up-group-count">${items.length}</span></div><div class="up-group-body">`;
      items.forEach(c=>{
        // «Фамилия И.О.» в обоих видах: длинные ФИО занимают 2-3 строки
        // на мобиле, а полная фамилия + инициалы — компактно и читаемо.
        // shortParty нормализует длинные названия организаций
        // (ПАО Сбербанк, МТУ Росимущества), shortName — сокращает только
        // имя/отчество до инициалов, фамилию оставляет целой.
        const pl=shortName(shortParty(c.plaintiff));
        const df=shortName(shortParty(c.defendant));
        const rc=c.sberbankRole==='plaintiff'?'plaintiff':c.sberbankRole==='defendant'?'defendant':'third';
        const timeTxt=c.hearingTime||'—';
        const zone=hearingZoneLabel(c);
        const showDate=(g.key==='week'||g.key==='later');
        const datePrefix=showDate?`<span class="up-date">${escHtml(c.hearingDate.toLocaleDateString('ru-RU',{day:'numeric',month:'short',timeZone:hearingTimezone(c)}))}</span>`:'';
        const stageBadge=c.stage==='cassation'
          ?'<span class="badge badge-cassation badge-compact">Кассация</span>'
          :c.stage==='appeal'
          ?'<span class="badge badge-appeal badge-compact">Апелл.</span>'
          :'<span class="badge badge-fi badge-compact">1 инст.</span>';
        // В панели «Ближайшие» не выводим ни тип заседания, ни 🔄 «с начала»:
        // всё это видно в таблице/drawer. Оставляем только редкий заметный
        // маркер перехода апелляции к правилам 1-й инстанции.
        const upChips=c.appealToFirstInstanceRules
          ?'<span class="badge badge-to-fi badge-compact">⚠</span>'
          :'';
        // Суд + судья на всех стадиях — как в таблице и мобильной карточке.
        // Прежде подпись рисовалась только для 1-й инст.: считалось, что
        // апелляция в регионе одна и бейдж «Апелл.» её и называет. Для
        // территорий с несколькими апел-судами (Свердловский облсуд + Суд
        // ЯНАО) это неверно, да и судью-докладчика по бейджу не угадать.
        const court=courtLabel(c);
        const judgeFull=courtJudge(c);
        const judge=judgeFull?' · '+shortName(judgeFull):'';
        // Тултип — расшифровка сокращений при наведении на десктопе
        // («Седьмой КСОЮ», «ХМАО-Югры», инициалы). filter(Boolean) — против
        // висячего « · » у касс. дел без судьи-докладчика (4 из 15).
        const courtTip=[courtTitle(c),judgeFull].filter(Boolean).join(' · ');
        const courtHtml=court?`<div class="up-court" title="${escHtml(courtTip)}">${escHtml(court)}${escHtml(judge)}</div>`:'';
        const drawerIdEsc=escHtml(caseCanonId(c)).replace(/'/g,'&#39;');
        // В «Ближайших» показываем только основной номер — старые номера
        // в скобках (после remand'а или объединения дел) перегружают строку.
        const caseShort=c.caseNumber.replace(/\s*\(.*$/, '');
        // Ссылка на карточку суда живёт в drawer — в списке «Ближайших»
        // иконку не дублируем, клик по элементу открывает drawer целиком.
        upHtml+=`<div class="upcoming-item" data-case="${drawerIdEsc}" role="button" tabindex="0" ${KBD_ACT} onclick="openDrawer('${drawerIdEsc}')">`+
          `<div class="up-time">${datePrefix}<span class="up-time-value">${escHtml(timeTxt)}</span>${zone?`<small class="hearing-zone">${escHtml(zone)}</small>`:""}</div>`+
          `<div class="up-body"><div class="up-head"><span class="upcoming-case">${escHtml(caseShort)}</span>${stageBadge}<span class="badge badge-${rc} badge-compact">${ROLE_LABELS[c.sberbankRole]||''}</span>${upChips}</div>${courtHtml}<div class="upcoming-parties">${highlightSberbank(pl)} vs ${highlightSberbank(df)}</div></div>`+
          `</div>`;
      });
      upHtml+='</div></div>';
    });
    upHtml+='</div>';
  }
  upHtml+='</div>';

  document.getElementById('analytics-row').innerHTML=upHtml;
}

/* ========== Meta / Footer ========== */
function renderMeta(){
  const lastVisit=localStorage.getItem(LAST_VISIT_KEY);
  const fmtMeta=d=>d.toLocaleString('ru-RU',{day:'2-digit',month:'2-digit',year:'numeric',hour:'2-digit',minute:'2-digit'});
  // Время ПРОГОНА, а не рендера страницы. До v127 здесь стояло
  // «Обновлено: new Date()» — и вчерашний снимок из кэша SW (см. «Свежесть
  // данных») подписывался сегодняшним временем: отличить его было нечем.
  // До первого наполнения новой территории штампа нет; время открытия
  // страницы нельзя выдавать за состоявшееся обновление картотеки.
  const stamp=currentDataStamp();
  let metaHtml=stamp?'Данные от: '+fmtMeta(stamp):'Ещё не обновлялось';
  // Снимок из офлайн-кэша подписываем явно — тем же штампом currentDataStamp,
  // второго механизма даты не заводим. navigator.onLine здесь только
  // ДОБАВЛЯЕТ метку (ложное false у него бывает, ложное true — нет... бывает
  // и оно, потому основной сигнал — факт чтения из кэша _dataFromCache).
  if(_dataFromCache||navigator.onLine===false){
    metaHtml='<span class="meta-offline">офлайн</span>'+metaHtml;
  }
  if(lastVisit){const lv=new Date(lastVisit);if(!isNaN(lv))metaHtml+='<br><span class="meta-last-visit">Пред. визит: '+fmtMeta(lv)+'</span>';}
  document.getElementById('meta-info').innerHTML=metaHtml;
}

/* ========== Filters ========== */
let searchDebounceTimer=null;
const SEARCH_DEBOUNCE_MS=300;
let __searchWasEmpty=true;
function onSearchInput(){
  const v=document.getElementById('search-input').value;
  // Кнопку-очистку переключаем сразу — это дешёвая операция.
  document.getElementById('search-clear').classList.toggle('visible',v.length>0);
  // На первом непустом символе — проскроллить к списку дел, чтобы юристу
  // не пришлось руками промахивать «Ближайшие заседания»/«Сводку».
  // Дальше при наборе не дёргаем — позиция уже там, где нужно.
  if(v.length>0&&__searchWasEmpty){
    // Якорь — полоса списка целиком (капсула + счётчик): она липкая, и
    // подвести надо именно её под шапку, иначе список начнётся ПОД полосой,
    // а прицел уедет на её высоту.
    const anchor=document.getElementById('list-bar')
      ||document.getElementById('table-counter')
      ||document.getElementById('mobile-cards')
      ||document.querySelector('.table-wrap');
    if(anchor){
      // Поправку на шапку берём, только если она РЕАЛЬНО липкая: с 14.08.2026
      // на телефоне она статична и уезжает вместе с контентом — вычитать
      // нечего, иначе прицел встанет на её высоту ниже нужного. Читаем
      // computed style, а не брейкпойнт: правило живёт в CSS, дублировать
      // 768px в JS — заводить вторую точку правды.
      const hdr=document.querySelector('.app-header');
      const headerH=(hdr&&getComputedStyle(hdr).position==='sticky')?hdr.offsetHeight:0;
      const top=anchor.getBoundingClientRect().top+window.scrollY-headerH-8;
      window.scrollTo({top:Math.max(0,top),behavior:'smooth'});
    }
  }
  __searchWasEmpty=v.length===0;
  // Применение фильтров дорогое (перерисовка таблицы и карточек),
  // поэтому откладываем на 300мс после последнего ввода.
  if(searchDebounceTimer)clearTimeout(searchDebounceTimer);
  searchDebounceTimer=setTimeout(()=>{searchDebounceTimer=null;applyFilters();},SEARCH_DEBOUNCE_MS);
}
function clearSearch(){
  document.getElementById('search-input').value='';
  document.getElementById('search-clear').classList.remove('visible');
  __searchWasEmpty=true;
  if(searchDebounceTimer){clearTimeout(searchDebounceTimer);searchDebounceTimer=null;}
  applyFilters();
}
function filterNewCases(e){
  if(e.target.closest('.dismiss'))return;
  document.getElementById('filter-status').value='new';
  applyFilters();
}
function dismissNewBanner(e){
  e.stopPropagation();
  dismissedNewBanners.add(activeScope());
  document.getElementById('new-cases-banner').style.display='none';
}

// Архивность дела с учётом трека: у bank-дел решает ТОЛЬКО файл-источник
// (_bankArchived — свои окна ожидания ИЛ), у основных — предвычисленный флаг.
function caseArchived(c){
  return c._bankTrack?!!c._bankArchived:(c.computed?c.computed.archived:isArchived(c));
}
// Есть ли у дела лист на ИСПОЛНЕНИЕ решения (обеспечительные не считаются —
// у них свой бейдж «🛡» и они не закрывают ожидание ИЛ).
function hasEnforcementWrit(c){
  return (c.writs||[]).some(w=>classifyWritKind(w,c)==='enforcement');
}
// Обеспечительная мера — самостоятельная очередь контроля в треке банка.
function hasInterimWrit(c){
  return (c.writs||[]).some(w=>classifyWritKind(w,c)==='interim');
}
// Сколько дней дело ждёт исполнительный лист. Якорь — legal_force_est
// (расчётная дата вступления решения в силу по ГПК: мотивировка/вручение
// копии + месяц, заочные — ст. 237/формула ВС; считает bank_legal_force_est
// на бэкенде — в JS календаря нет, поле приезжает готовым в cases_bank.json).
// null — если ждать нечего: лист уже есть, дело не решено, даты нет.
// Отрицательное значение (решение ещё не в силе) отдаём как есть — ожидание
// формально не началось, бейдж его не показывает.
// Ждёт ли дело исполнительный лист — ОДИН предикат на все точки (KPI-плитка,
// счётчик чипа, фильтр, бейдж). До 31.07.2026 их было три разных, и ни одна не
// смотрела на исход: дела с отказом в иске и присоединённые к другим числились
// «ждущими» лист, которого не будет никогда.
// writ_expected приезжает готовым из cases_bank.json (bank_writ_expected на
// бэкенде — там же архивные окна); своей копии правила в JS сознательно нет.
function awaitsWrit(c){
  if(!c||!c._bankTrack||c.status!=='decided')return false;
  if(c._fi&&c._fi.writ_expected===false)return false;
  // Ручная пометка «лист не нужен» (21.08.2026): добровольное погашение долга
  // после решения из карточки суда не видно вовсе, юрист помечает дело из
  // админки. Штамп готовый — своей копии правила в JS по-прежнему нет.
  if(writWaivedInfo(c))return false;
  return !hasEnforcementWrit(c);
}
// Короткие подписи причин — зеркало WRIT_WAIVE_REASONS (lifecycle.py).
const WRIT_WAIVE_LABELS={debt_paid:'долг погашен',not_requested:'не запрашиваем',other:'иное'};
// Ручная пометка дела: {reason, at, by} или null. Пустой reason пометкой не
// считается — так снятие можно записать пустым объектом.
function writWaivedInfo(c){
  const w=c&&c._fi&&c._fi.writ_waived;
  return w&&w.reason?w:null;
}
function writWaivedBadgeHtml(c){
  const w=writWaivedInfo(c);
  if(!w)return '';
  const why=WRIT_WAIVE_LABELS[w.reason]||'иное';
  const at=w.at?formatDate(parseDate(w.at)):'';
  const by=w.by?', отметил '+escHtml(w.by):'';
  return `<span class="badge badge-compact badge-writ-waived" title="Исполнительный лист по делу не ожидается: ${escHtml(why)}${at?', '+escHtml(at):''}${by}">🚫 лист не нужен</span>`;
}
function awaitingWritDays(c){
  if(!awaitsWrit(c))return null;
  const est=parseDate((c._fi&&c._fi.legal_force_est)||'');
  if(!est)return null;
  return -dayDiff(est);
}
// Порог тревоги: реальная выдача листа — +40..55 дн от решения
// (classify_writ_kind), потолок ожидания на бэкенде — BANK_WRIT_WAIT_MAX_DAYS
// (180 дн). До 30 дн — норма, 30-60 — присмотреться, дольше — просрочено.
function awaitingWritLevel(d){
  return d===null||d<=0?'':d>60?'overdue':d>30?'watch':'normal';
}
// Бейдж «⏳ ждёт ИЛ N дн.» — в строке таблицы, мобильной карточке и hero
// drawer'а. Плитка «Ждут ИЛ» даёт только счётчик, а юристу нужен приоритет
// внутри очереди: 30 дел из 38 уже в силе, разброс ожидания — до 79 дней.
function awaitingWritBadgeHtml(c){
  const d=awaitingWritDays(c);
  const lvl=awaitingWritLevel(d);
  if(!lvl)return '';
  return `<span class="badge badge-compact badge-await-writ aw-${lvl}" title="Решение вступило в силу ${escHtml(formatDate(parseDate(c._fi.legal_force_est)))} (расчётно), исполнительный лист не выдан">⏳ ждёт ИЛ ${d} дн.</span>`;
}
/* ── Срок для возражений на апел. жалобу (ст. 325 ГПК) ──────────────────────
 * Готовый штамп first_instance.objections_due (ISO) считает Python
 * (appeal_objections_deadline в lifecycle.py) из движения жалобы — своей копии
 * правил в JS нет, как и у writ_expected / legal_force_est.
 * Шкала ОБРАТНАЯ к «ждёт ИЛ»: там копятся дни ожидания, тут тают дни до срока.
 */
function objectionsDaysLeft(c){
  const due=(c&&c._fi&&c._fi.objections_due)||'';
  return due?dayDiff(due):null;
}
/* Уровень срочности. Полярность задаёт АПЕЛЛЯНТ: возражения пишет тот, против
 * кого подана жалоба. is_bank===true → жалоба банка, срок для противника,
 * тревожить юриста нечем. is_bank===false → срок наш, красим по остатку.
 * null («знаем, что неопределимо» — соответчики) → строку показываем, но без
 * срочности: пропущенный процессуальный срок дороже лишней строки, а кричать
 * не о чем. Читаем c._fi напрямую: VM коэрсит !! и теряет разницу false/null. */
function objectionsLevel(c){
  const d=objectionsDaysLeft(c);
  if(d===null||d<0)return '';
  const isBank=(c&&c._fi)?c._fi.appeal_appellant_is_bank:undefined;
  if(isBank!==false)return 'calm';
  return d<=2?'overdue':d<=7?'watch':'normal';
}
function objectionsBadgeHtml(c){
  const lvl=objectionsLevel(c);
  if(!lvl||lvl==='calm')return '';
  const d=objectionsDaysLeft(c);
  const дата=formatDate(parseDate(c._fi.objections_due)).replace(/\.\d{4}$/,'');
  return `<span class="badge badge-compact badge-objections aw-${lvl}" title="Суд установил срок для представления возражений на апелляционную жалобу — до ${escHtml(formatDate(parseDate(c._fi.objections_due)))}, осталось ${d} дн.">⏳ возражения до ${дата}</span>`;
}
/* Строка «Ключевых дат». Показываем и после истечения — «Ключевые даты» это
 * регистр реквизитов (там же лежат прошедшие «Поступление» и «Решение»), —
 * но цветом-срочностью только пока срок идёт. */
function objectionsKvHtml(c){
  const due=(c&&c._fi&&c._fi.objections_due)||'';
  if(!due)return '';
  const d=objectionsDaysLeft(c);
  const lvl=objectionsLevel(c);
  const хвост=(d===null||d<0)
    ? ` <span style="color:var(--slate-500);font-weight:500;">(срок истёк)</span>`
    : (lvl&&lvl!=='calm')
      ? ` <span class="kv-await aw-${lvl}">осталось ${d} дн.</span>`
      : ` <span style="color:var(--slate-500);font-weight:500;">(осталось ${d} дн.)</span>`;
  return `<div class="kv-k">⏳ Возражения до</div><div class="kv-v kv-mono">${formatDate(parseDate(due))}${хвост}</div>`;
}
// Текущий раздел. «Мои» остаются полноценным режимом и при нуле звёзд —
// тогда интерфейс показывает объясняющий empty-state.
function mineModeOn(){return filterMineActive;}
function activeScope(){return mineModeOn()?'mine':(bankViewActive?'bank':'main');}
function combinedDataset(){return allCases.concat(bankLoaded?bankCases:[]);}
function mineDataset(){return combinedDataset().filter(c=>isWatchedCase(c));}
// Активный датасет до фильтров: в «Моих» это объединение двух картотек.
function activeDataset(){
  if(mineModeOn())return combinedDataset();
  return bankViewActive?bankCases:allCases;
}
// Область, по которой считаются KPI и бейджи общих фильтров.
function scopedDataset(){return mineModeOn()?mineDataset():activeDataset();}
function watchlistHasBankEntries(){
  for(const x of watchlist)if(String(x).includes('|'))return true;
  return false;
}
// Поисковый блоб дела — ЕДИНСТВЕННЫЙ источник и для предиката applyFilters,
// и для глобального поиска по остальным разделам: две склейки разъехались бы.
// Чистая функция — гоняется node-тестом.
function caseSearchBlob(c){
  return c.computed?c.computed.searchBlob:[c.caseNumber,c.plaintiff,c.defendant,c.category,c.firstInstanceCourt,c.lastEvent,c.notes].join(' ').toLowerCase();
}
// Совпадения поиска в списке. Архивные не берём (обе выдачи по умолчанию
// их тоже не показывают). Чистая функция — гоняется node-тестом.
// ⚠️ Единственное место, где строится список кросс-совпадений: countSearchMatches
// — обёртка над ним, вторая реализация разъехалась бы со счётчиком молча.
function collectSearchMatches(list,q){
  return list.filter(c=>!caseArchived(c)&&caseSearchBlob(c).includes(q));
}
function countSearchMatches(list,q){
  return collectSearchMatches(list,q).length;
}
// Минимальная длина запроса для подмешивания остальных разделов. Одиночная
// буква даёт бессмысленную выдачу, а первый же кросс-поиск в сессии тянет
// 1.6 МБ cases_bank.json — качать их ради неё незачем.
const CROSS_MIN_QUERY=2;
const SEARCH_SCOPE_PRIORITY=['mine','main','bank'];
const SEARCH_SCOPE_LABELS={mine:'Мои дела',main:'Основные',bank:'Иски банка'};
// Чистая сборка глобального хвоста. already — уже отфильтрованная выдача
// текущего раздела. Set по ссылке на объект убирает главный источник дублей:
// «Мои» состоят из тех же объектов, что «Основные» и «Иски банка».
function buildGlobalSearchTail(currentScope,q,lists,already){
  const items=[];
  const groups=[];
  if(!q||q.length<CROSS_MIN_QUERY)return {items,groups};
  const seen=new Set(already||[]);
  SEARCH_SCOPE_PRIORITY.forEach(scope=>{
    if(scope===currentScope)return;
    const matches=collectSearchMatches((lists&&lists[scope])||[],q)
      .filter(c=>!seen.has(c));
    if(!matches.length)return;
    const offset=items.length;
    matches.forEach(c=>seen.add(c));
    items.push(...matches);
    groups.push({scope,label:SEARCH_SCOPE_LABELS[scope],offset,count:matches.length});
  });
  return {items,groups};
}
// Индекс первого дела хвоста: до него — выдача текущего раздела.
function crossStartIdx(){return searchGroups.length?searchGroups[0].start:filteredCases.length;}
function searchGroupAt(idx){return searchGroups.find(g=>g.start===idx)||null;}
function applyFilters(){
  const q=document.getElementById('search-input').value.toLowerCase();
  const st=document.getElementById('filter-status').value;
  const cat=document.getElementById('filter-category').value;
  const court=document.getElementById('filter-court').value;
  const scope=activeScope();
  // Контекст каждого раздела живёт в собственных select'ах. Скрытые значения
  // других разделов сознательно не читаем — они сохраняются, но не фильтруют.
  const rl=scope==='main'
    ?document.getElementById('filter-role').value
    :scope==='mine'?document.getElementById('filter-mine-role').value:'all';
  const stg=scope==='main'
    ?document.getElementById('filter-stage').value
    :scope==='mine'?document.getElementById('filter-mine-stage').value:'all';
  const bankControl=scope==='bank'
    ?document.getElementById('filter-bank-control').value:'all';
  const mineSource=scope==='mine'
    ?document.getElementById('filter-mine-source').value:'all';
  // Ленивый архив трека: первый клик чипа «Архив» в bank-режиме тянет
  // cases_bank_archive.json; по готовности фильтр пересчитается сам.
  // Догруженные архив/список меняют состав датасета — перед пересчётом
  // фильтров освежаем и опции (суды/категории), иначе суд, живущий только
  // в архиве, не попадёт в выпадашку.
  if(scope==='bank'&&st==='archived'&&!bankArchiveLoaded&&!bankArchiveLoading){
    ensureBankArchive().then(()=>{populateFilterOptions();applyFilters();});
  }
  // «Мои» объединяют звёзды обеих картотек. Для composite-звёзд загружаем
  // и активный список, и архив банка: сохранённое дело не должно исчезнуть
  // только потому, что перешло в архив.
  const mineOn=mineModeOn();
  if(mineOn&&watchlistHasBankEntries()){
    if(!bankLoaded&&!bankListLoading){
      loadBankDataset()
        .then(()=>{
          if(!bankLoaded)return false;
          return !bankArchiveLoaded?ensureBankArchive().then(()=>true):true;
        })
        .then(ok=>{if(ok!==false){populateFilterOptions();applyFilters();}});
    }else if(bankLoaded&&!bankArchiveLoaded&&!bankArchiveLoading){
      ensureBankArchive().then(()=>{populateFilterOptions();applyFilters();});
    }
  }
  filteredCases=activeDataset().filter(c=>{
    const archived=caseArchived(c);
    // Поиск в «Моих» остаётся внутри watchlist: строка поиска больше не
    // превращает раздел в незаметный глобальный поиск.
    if(mineOn&&!isWatchedCase(c))return false;
    if(mineSource==='main'&&c._bankTrack)return false;
    if(mineSource==='bank'&&!c._bankTrack)return false;
    if(st==='archived'){if(!archived)return false;}
    else if(st==='new'){if(!isNewCase(c))return false;}
    else if(st==='today'){const d=c.nextDate?dayDiff(c.nextDate,hearingTimezone(c)):null;if(archived||c.status!=='active'||d===null||d<0||d>1)return false;}
    else if(st==='week'){const d=c.nextDate?dayDiff(c.nextDate,hearingTimezone(c)):null;if(archived||c.status!=='active'||d===null||d<0||d>7)return false;}
    else if(st==='all'){if(archived)return false;}
    else if(st==='active'){if(c.status!=='active'||archived)return false;}
    else if(st==='scheduled'||st==='postponed'||st==='suspended'||st==='paused'||st==='awaiting'){if(c.detailedStatus!==st||archived)return false;}
    else if(st==='decided'){if((c.status!=='decided'&&c.status!=='returned')||archived)return false;}
    else if(st==='lost'){if(getResultFavor(c)!=='unfavorable')return false;}
    // Контроль трека банка — отдельная ось, не общий статус.
    if(bankControl!=='all'&&!bankControlMatches(c,bankControl))return false;
    if(rl!=='all'&&c.sberbankRole!==rl)return false;
    if(cat!=='all'&&c.category!==cat)return false;
    if(court!=='all'&&courtFilterKey(c)!==court)return false;
    if(stg!=='all'&&stageGroup(c)!==stg)return false;
    if(q&&!caseSearchBlob(c).includes(q))return false;
    return true;
  });

  // Таблица сортировки timestamp-полей → ключ в computed, если есть.
  const TS_FIELDS={dateReceived:'tsDateReceived',nextDate:'tsNextDate',lastEventDate:'tsLastEventDate'};
  // Чип «Ждут ИЛ» — это очередь работы, а не список: при relevance-сортировке
  // (дефолт) она вырождалась бы в «все рассмотренные вперемешку». Ставим
  // дольше всех ждущих наверх; явную сортировку по колонке юрист не теряет.
  const очередьИЛ=scope==='bank'&&bankControl==='awaiting_writ';
  filteredCases.sort((a,b)=>{
    if(очередьИЛ&&sortField==='relevance'){
      const da=awaitingWritDays(a),db=awaitingWritDays(b);
      if(da!==null||db!==null){
        if(da===null)return 1;
        if(db===null)return -1;
        if(da!==db)return db-da;
      }
    }
    // Relevance sort: новые → с назначенной датой (ближайшая впереди) → поступили без даты → рассмотренные → архив
    if(sortField==='relevance'){
      const rankOf=x=>{
        if(isNewCase(x)&&!isCaseRead(x))return 0;
        if(caseArchived(x))return 4;
        if(x.status==='active'&&x.nextDate)return 1;
        if(x.status==='active')return 2;
        return 3;
      };
      const ra=rankOf(a),rb=rankOf(b);
      if(ra!==rb)return ra-rb;
      const cA=a.computed||{},cB=b.computed||{};
      if(ra===1){
        // С назначенной датой: сначала сегодня/будущее по возрастанию, прошедшие — в конец подгруппы
        const todayTs=new Date(new Date().toDateString()).getTime();
        const ta=cA.tsNextDate||0, tb=cB.tsNextDate||0;
        const pa=ta<todayTs?1:0, pb=tb<todayTs?1:0;
        if(pa!==pb)return pa-pb;
        return pa?tb-ta:ta-tb;
      }
      if(ra===0){
        // Новые: самые свежие первыми (по дате поступления)
        return (cB.tsDateReceived||0)-(cA.tsDateReceived||0);
      }
      if(ra===2){
        // Поступили без даты: по последнему движению, свежие первыми
        return (cB.tsLastEventDate||0)-(cA.tsLastEventDate||0);
      }
      // Рассмотренные / архив: самые свежие решения первыми
      return (cB.tsLastEventDate||0)-(cA.tsLastEventDate||0);
    }
    let va,vb;
    const tsKey=TS_FIELDS[sortField];
    if(tsKey&&a.computed&&b.computed){va=a.computed[tsKey];vb=b.computed[tsKey];}
    else if(tsKey){va=new Date(a[sortField]||'1970-01-01').getTime();vb=new Date(b[sortField]||'1970-01-01').getTime();}
    else if(sortField==='court'){va=courtLabel(a)||'';vb=courtLabel(b)||'';}
    else if(sortField==='state'){
      const ord={scheduled:1,postponed:2,suspended:3,paused:4,awaiting:5,decided:6};
      va=(a.status==='decided'||a.status==='returned')?0:(ord[a.detailedStatus]||9);
      vb=(b.status==='decided'||b.status==='returned')?0:(ord[b.detailedStatus]||9);
    }
    else{va=a[sortField]||'';vb=b[sortField]||'';}
    if(sortField==='detailedStatus'){const ord={scheduled:1,postponed:2,suspended:3,paused:4,awaiting:5,decided:6};va=ord[va]||9;vb=ord[vb]||9;}
    if(typeof va==='string'){va=va.toLowerCase();vb=(vb||'').toLowerCase();}
    if(va<vb)return sortDir==='asc'?-1:1;if(va>vb)return sortDir==='asc'?1:-1;return 0;
  });

  // Глобальный поиск: после отсортированной выдачи текущего раздела добавляем
  // остальные разделы. Их контекстные фильтры не переносим — роль, стадия и
  // банковский контроль относятся только к открытому разделу. «Мои» идут
  // раньше исходных картотек и забирают свои объекты из следующих групп.
  const primaryCount=filteredCases.length;
  const globalTail=buildGlobalSearchTail(scope,q,{
    mine:mineDataset(),
    main:allCases,
    bank:bankLoaded?bankCases:[],
  },filteredCases);
  searchGroups=globalTail.groups.map(g=>({...g,start:primaryCount+g.offset}));
  crossCount=globalTail.items.length;
  if(crossCount)filteredCases=filteredCases.concat(globalTail.items);

  // Reset focus если вышел за границы
  if(focusedRowIdx>=filteredCases.length)focusedRowIdx=filteredCases.length-1;
  // Пагинация начинается заново при любом изменении фильтров/поиска/сортировки.
  renderLimit=RENDER_CHUNK;
  // KPI и «Ближайшие заседания» зависят от активного датасета и mine-режима —
  // перерисовываем вместе с таблицей (дёшево: O(n) по датасету).
  renderDatasetSwitch();renderNewCasesBanner();renderChipBar();renderStats();renderAnalytics();renderTable();renderMobileCards();renderCounter();renderSearchCrossHint();
}

function toggleSort(f){
  if(sortField===f)sortDir=sortDir==='asc'?'desc':'asc';
  else{sortField=f;sortDir='desc';}
  try{localStorage.setItem(SORT_PREF_KEY,JSON.stringify({field:sortField,dir:sortDir}));}catch(e){}
  applyFilters();
}

/* ========== Chip-bar ========== */
// Бейдж «🧾 ИЛ» — по делу есть записи вкладки «ИСПОЛНИТЕЛЬНЫЕ ЛИСТЫ»
// (трек исков банка, fi.writs из cases_bank.json). Тултип перечисляет
// дату/статус каждого листа. У дел основной базы поля нет — пусто.
// Архивность для отображения: track-осведомлённая (caseArchived) — у bank-дел
// решает файл-источник, у основных — прежняя isArchived.
function viewArchived(c){return caseArchived(c);}
// Тип исполнительного листа (зеркало classify_writ_kind из lifecycle.py):
// суд тип не публикует, различает дата — лист ДО даты решения выдан на
// обеспечительные меры (арест, первые дни после подачи иска), ПОСЛЕ — на
// принудительное исполнение (реально +40..55 дн от решения).
// ⚠️ Якорь — ЗАМОРОЖЕННАЯ decision_date, а не hearing_date: последняя
// перечитывается каждым прогоном и уедет вперёд, назначь суд по решённому делу
// заседание (судебные расходы, индексация, разъяснение) — лист на исполнение
// молча стал бы обеспечительным. hearing_date — фолбэк для архивных записей.
function classifyWritKind(w,c){
  const issue=parseDate(w.issue_date||'');
  if(!issue)return 'unknown';
  const fi=c._fi||{};
  const anchor=parseDate(fi.decision_date||'')||parseDate(fi.hearing_date||'');
  if(!anchor)return 'interim';
  return issue>=anchor?'enforcement':'interim';
}
// Бейдж «🏦» — дело из картотеки «Иски банка», показывается там, где рядом
// есть основные дела (объединённый «★ Мои» — независимо от выбранного
// сегмента, drawer по ссылке из дайджеста): внутри чистой картотеки банка
// он был бы на каждой строке и только шумел.
// Бейдж 🏦 картотеки банка на карточках «★ Мои» УДАЛЁН 11.08.2026 решением
// юриста: роль банка и так видна из строки сторон (ПАО Сбербанк подсвечен
// истцом), принадлежность к внутренней картотеке в mine-списке не нужна.
// Не возвращать (страж test_bank_track_badge_stays_removed).
// Тултип заочного решения — общий для пилюли и для суффикса в бейдже
// результата: текст объясняет, по какой ветке считается вступление в силу,
// и в двух местах он обязан быть один (разъезд формулировок читался бы как
// разные сроки по одному делу). Чистая функция — гоняется node-тестом.
function defaultJudgmentTitle(c){
  const served=(c&&c._fi&&c._fi.default_copy_served_date)||'';
  return served
    ?`Заочное решение; копия вручена ответчику ${served} — сроки отмены и апелляции идут от вручения`
    :'Заочное решение; сведений о вручении копии нет — вступление в силу по формуле ВС (3 + 7 раб. дн + месяц)';
}
// Бейдж «🌙 Заочное» — решение вынесено в заочном производстве (ст. 233 ГПК):
// срок вступления в силу считается иначе (вручение копии + 7 раб. дн + месяц,
// без сведений о вручении — формула ВС: 3 + 7 раб. дн + месяц), поэтому тип
// решения читается рядом с результатом, а не конкурирует с номером и стадией
// в шапке. Поле default_judgment штампует split_bank_track — events фронт
// не грузит.
// opts.skipNeutral — нейтральную заочность в списках печатает не эта функция,
// а тихая метка defaultJudgmentQuietHtml: вторая пилюля рядом с результатом
// спорила с ним за внимание на каждом пятом деле трека (100 заочных из 509 на
// 13.08.2026). Особые состояния отмены тихой меткой не заменяются НИКОГДА —
// там цвет и есть сигнал.
// Hero drawer'а бейджа результата не имеет и зовёт функцию без opts —
// нейтральная пилюля остаётся его краткой сводкой.
function defaultJudgmentBadgeHtml(c,opts){
  if(!c||!c._bankTrack||!(c._fi&&c._fi.default_judgment))return '';
  // Особый порядок отмены (ст. 237-243 ГПК) важнее самого признака заочности:
  // пока заявление на рассмотрении, взыскание под угрозой, а после отмены
  // решения нет вовсе. Блок default_cancellation штампует split_bank_track.
  const dc=(c._fi.default_cancellation)||{};
  if(dc.outcome==='cancelled'){
    return `<span class="badge badge-compact badge-default-vacated" title="${escHtml('Заочное решение отменено '+(dc.outcome_date||'')+' (ст. 241 ГПК) — дело рассматривается заново')}">🌙 Заочное отменено</span>`;
  }
  if(dc.outcome==='pending'){
    const hd=dc.hearing_date?`; заседание ${dc.hearing_date}`:'';
    return `<span class="badge badge-compact badge-default-pending" title="${escHtml('Ответчик подал заявление об отмене заочного решения '+(dc.filed_date||'')+' (ст. 237 ГПК)'+hd)}">🌙 Отмена заочного</span>`;
  }
  if(opts&&opts.skipNeutral)return '';
  return `<span class="badge badge-compact badge-default-judgment" title="${escHtml(defaultJudgmentTitle(c))}">🌙 Заочное</span>`;
}
// «🌙 заочное» — ТИХАЯ метка в ряду метаданных под результатом (решение
// юриста 13.08.2026): пилюля рядом с бейджем результата конкурировала с ним
// за внимание и добавляла карточке третий ярус, а строчный серый текст
// сообщает тот же факт, не претендуя на вес исхода.
// Только нейтральный случай: при особом порядке отмены (pending/cancelled)
// метки нет — там работает цветная пилюля defaultJudgmentBadgeHtml.
// Чистая функция — гоняется node-тестом (test_frontend_writs.py).
function defaultJudgmentQuietHtml(c){
  if(!c||!c._bankTrack||!(c._fi&&c._fi.default_judgment))return '';
  // Ветки-исключения зеркалят defaultJudgmentBadgeHtml дословно: отказ в
  // отмене (outcome='refused') особым состоянием НЕ считается — решение
  // устояло, признак заочности снова нейтральный и обязан ехать меткой,
  // иначе он пропал бы из строки вовсе (пилюлю там уже погасил skipNeutral).
  const oc=((c._fi.default_cancellation)||{}).outcome;
  if(oc==='pending'||oc==='cancelled')return '';
  return `<span class="state-quiet" title="${escHtml(defaultJudgmentTitle(c))}">🌙 заочное</span>`;
}
// Строка «Копия ответчику» в «Ключевых датах» drawer — только у заочных:
// юристу важно видеть, по какой ветке посчитана дата «Вступило в силу».
// Чистая функция — гоняется node-тестом (test_frontend_writs.py).
// Строки особого порядка отмены заочного решения в «Ключевых датах» drawer.
// Чистая функция — гоняется node-тестом (test_frontend_writs.py).
function defaultCancellationKvHtml(c){
  const dc=((c&&c._fi&&c._fi.default_cancellation))||{};
  if(!dc.outcome)return '';
  let out='';
  if(dc.filed_date){
    out+=`<div class="kv-k">🌙 Заявление об отмене</div><div class="kv-v kv-mono">${escHtml(dc.filed_date)} <span style="color:var(--slate-500);font-weight:500;">(ст. 237 ГПК, в тот же суд)</span></div>`;
  }
  if(dc.hearing_date){
    const хвост=dc.outcome==='pending'
      ?' <span style="color:var(--slate-500);font-weight:500;">(рассмотрение)</span>':'';
    out+=`<div class="kv-k">📅 Заседание по заявлению</div><div class="kv-v kv-mono">${escHtml(dc.hearing_date)}${хвост}</div>`;
  }
  if(dc.outcome==='cancelled'){
    out+=`<div class="kv-k">⚠️ Решение отменено</div><div class="kv-v kv-mono">${escHtml(dc.outcome_date||'')} <span style="color:var(--slate-500);font-weight:500;">(дело рассматривается заново)</span></div>`;
  }else if(dc.outcome==='refused'){
    out+=`<div class="kv-k">✅ В отмене отказано</div><div class="kv-v kv-mono">${escHtml(dc.outcome_date||'')} <span style="color:var(--slate-500);font-weight:500;">(пошёл месяц на апелляцию)</span></div>`;
  }
  return out;
}
function defaultCopyKvHtml(c){
  const fi=(c&&c._fi)||{};
  if(!fi.default_judgment)return '';
  let v;
  if(fi.default_copy_served_date){
    v=`${escHtml(fi.default_copy_served_date)} <span style="color:var(--slate-500);font-weight:500;">(срок — от вручения)</span>`;
  }else if(fi.default_copy_returned){
    v=`возвратилась невручённой <span style="color:var(--slate-500);font-weight:500;">(расчёт по формуле ВС)</span>`;
  }else{
    v=`сведений о вручении нет <span style="color:var(--slate-500);font-weight:500;">(расчёт по формуле ВС)</span>`;
  }
  return `<div class="kv-k">🌙 Копия ответчику</div><div class="kv-v kv-mono">${v}</div>`;
}
// Строка «Присоединено к делу» в «Ключевых датах» drawer. Номер приёмника суд
// НЕ публикует — его подбирает resolve_bank_merged_targets по совпадению
// сторон, поэтому пометка «предположительно» обязательна: юрист должен видеть,
// что это догадка системы, а не факт из карточки. Номер кликабелен, если
// приёмник уже загружен в датасет.
// Чистая функция — гоняется node-тестом (test_frontend_writs.py).
function mergedIntoKvHtml(c){
  const fi=(c&&c._fi)||{};
  if(!fi.merged&&c.result!=='merged')return '';
  const num=bareCaseNumber(fi.merged_into||'');
  if(!num){
    return `<div class="kv-k">🔗 Присоединено</div><div class="kv-v">к другому делу <span style="color:var(--slate-500);font-weight:500;">(номер суд не публикует)</span></div>`;
  }
  // Показываем голый номер (как везде в интерфейсе), а открываем по полному id
  // из записи: findCaseByNumber сверяет caseNumber, а у дела 1-й инстанции это
  // j.id целиком — со «скобочным двойником» прошлого года («2-191/2026
  // (2-979/2025;)»). По голому номеру дело просто не нашлось бы.
  const esc=escHtml(num);
  const idEsc=escHtml(fi.merged_into||'').replace(/'/g,'&#39;');
  const known=!!findCaseByNumber(fi.merged_into||'');
  const v=known
    ?`<a href="#" onclick="openDrawer('${idEsc}');return false;">${esc}</a>`
    :`<span class="kv-mono">${esc}</span>`;
  const пометка=fi.merged_into_guess
    ?` <span style="color:var(--slate-500);font-weight:500;">(предположительно)</span>`:'';
  return `<div class="kv-k">🔗 Присоединено к делу</div><div class="kv-v">${v}${пометка}</div>`;
}
// Бейджи листов: «🧾 ИЛ» — есть лист на исполнение решения, «🛡 Обеспечение» —
// есть обеспечительный (арест). Могут стоять одновременно.
// withDate — вынести дату свежайшего листа в текст бейджа (мобильная карточка:
// тултипа на тач-экране нет вообще, а ради одной даты открывать drawer дорого).
// В таблице десктопа тултип рабочий, там текст бейджа не трогаем.
function writBadgeHtml(c,withDate){
  if(!c.writs||!c.writs.length)return '';
  const kinds=c.writs.map(w=>classifyWritKind(w,c));
  const title=c.writs.map(w=>`${w.issue_date||''} ${w.status||''}`.trim()).filter(Boolean).join(', ');
  let html='';
  if(kinds.some(k=>k!=='interim')){
    const даты=c.writs.filter(w=>classifyWritKind(w,c)!=='interim')
      .map(w=>parseDate(w.issue_date||'')).filter(Boolean).sort();
    // «30.06.2026» → «30.06»: год в списке только съедает ширину.
    const дата=withDate&&даты.length?' '+formatDate(даты[даты.length-1]).replace(/\.\d{4}$/,''):'';
    html+=`<span class="badge badge-compact badge-writ" title="Исполнительные листы: ${escHtml(title)}">🧾 ИЛ${дата}</span>`;
  }
  if(kinds.some(k=>k==='interim'))
    html+=`<span class="badge badge-compact badge-writ-interim" title="Обеспечительные меры: ${escHtml(title)}">🛡 Обеспечение</span>`;
  return html;
}
// Мобильная карточка (перекомпоновка 28.07.2026, решение юриста): вместо кучи
// пилюль в шапке — 🛡-иконка перед бейджем стадии + строка трека под чертой.
// 🛡 без слова: обеспечительный лист — фоновый факт, слово «Обеспечение»
// съедало место у номера дела. Подробности — в title (на тач-экране тултипа
// нет, но полная секция листов есть в drawer).
function writShieldIconHtml(c){
  if(!c.writs||!c.writs.length)return '';
  const interim=c.writs.filter(w=>classifyWritKind(w,c)==='interim');
  if(!interim.length)return '';
  const title=interim.map(w=>`${w.issue_date||''} ${w.status||''}`.trim()).filter(Boolean).join(', ');
  return `<span class="mc-shield" title="Обеспечительные меры: ${escHtml(title)}">🛡</span>`;
}
// Строка трека под чертой мобильной карточки. Состояния взаимоисключающие:
// лист на исполнение выдан → «🧾 ИЛ ДД.ММ», иначе решение в силе без листа →
// «⏳ ждёт ИЛ N дн.». Пусто — подвал карточки не рендерится вовсе.
function mcTrackLineHtml(c){
  // Срок возражений идёт ПЕРВЫМ: жёсткий процессуальный дедлайн важнее мягкой
  // очереди ожидания ИЛ. Пересечение почти невозможно — запись покидает трек
  // при подаче жалобы, и awaitingWritDays у неё уже null.
  const objLvl=objectionsLevel(c);
  if(objLvl&&objLvl!=='calm'){
    const d=objectionsDaysLeft(c);
    const дата=formatDate(parseDate(c._fi.objections_due)).replace(/\.\d{4}$/,'');
    return `<span class="mc-track-await aw-${objLvl}" title="Возражения на апелляционную жалобу — до ${escHtml(formatDate(parseDate(c._fi.objections_due)))}">⏳ возражения до ${дата}</span>`;
  }
  if(c.writs&&c.writs.some(w=>classifyWritKind(w,c)!=='interim')){
    const даты=c.writs.filter(w=>classifyWritKind(w,c)!=='interim')
      .map(w=>parseDate(w.issue_date||'')).filter(Boolean).sort();
    const дата=даты.length?' '+formatDate(даты[даты.length-1]).replace(/\.\d{4}$/,''):'';
    const title=c.writs.map(w=>`${w.issue_date||''} ${w.status||''}`.trim()).filter(Boolean).join(', ');
    return `<span class="mc-track-writ" title="Исполнительные листы: ${escHtml(title)}">🧾 ИЛ${дата}</span>`;
  }
  // Пометка «лист не нужен» — ПОСЛЕ листов (выданный лист важнее отметки о
  // ненадобности) и ДО ожидания: у помеченного дела awaitingWritDays уже null,
  // и без своей ветки подвал карточки просто опустел бы.
  const waived=writWaivedInfo(c);
  if(waived){
    const why=WRIT_WAIVE_LABELS[waived.reason]||'иное';
    return `<span class="mc-track-waived" title="Исполнительный лист не ожидается: ${escHtml(why)}">🚫 лист не нужен</span>`;
  }
  const d=awaitingWritDays(c);
  const lvl=awaitingWritLevel(d);
  if(!lvl)return '';
  return `<span class="mc-track-await aw-${lvl}" title="Решение вступило в силу ${escHtml(formatDate(parseDate(c._fi.legal_force_est)))} (расчётно), исполнительный лист не выдан">⏳ ждёт ИЛ ${d} дн.</span>`;
}
function countCasesByStatus(st){
  // Общие статус-чипы считают только текущую область. В «Моих» это строго
  // watchlist, поэтому и цифры, и последующая выдача используют один набор.
  return scopedDataset().filter(c=>{
    const archived=caseArchived(c);
    if(st==='all')return !archived;
    if(st==='new')return isNewCase(c);
    if(st==='today'){const d=c.nextDate?dayDiff(c.nextDate,hearingTimezone(c)):null;return !archived&&c.status==='active'&&d!==null&&d>=0&&d<=1;}
    if(st==='week'){const d=c.nextDate?dayDiff(c.nextDate,hearingTimezone(c)):null;return !archived&&c.status==='active'&&d!==null&&d>=0&&d<=7;}
    if(st==='active')return c.status==='active'&&!archived;
    if(st==='decided')return (c.status==='decided'||c.status==='returned')&&!archived;
    if(st==='archived')return archived;
    return false;
  }).length;
}
function bankControlMatches(c,control){
  if(control==='all')return !caseArchived(c);
  if(caseArchived(c))return false;
  if(control==='writs')return hasEnforcementWrit(c);
  if(control==='awaiting_writ')return awaitsWrit(c);
  if(control==='interim')return hasInterimWrit(c);
  return true;
}
function renderChipBar(){
  // Ряд 1 одинаков во всех разделах: общие статусы. Ряд 2 меняет только
  // контекст: роль/инстанция, контроль ИЛ либо источник/роль/инстанция.
  const barQuick=document.getElementById('chip-bar-quick');
  const barSegments=document.getElementById('chip-bar-segments');
  // Совместимость со старой разметкой (если где-то остался #chip-bar):
  const barLegacy=document.getElementById('chip-bar');
  if(!barQuick&&!barSegments&&!barLegacy)return;
  const scope=activeScope();
  const st=document.getElementById('filter-status').value;
  const nNew=countCasesByStatus('new');
  const nToday=countCasesByStatus('today');
  const nWeek=countCasesByStatus('week');
  // Чип «Архив» в bank-режиме до ленивой загрузки архива: честное число даёт
  // archived_count из корня cases_bank.json; меты нет (старый снимок) — «…»,
  // чип остаётся триггером загрузки и не врёт нулём. Скрываем только
  // достоверный ноль.
  const nArchChip=(scope==='bank'&&bankFileExists&&!bankArchiveLoaded)
    ?(bankArchivedMeta==null?'…':bankArchivedMeta)
    :countCasesByStatus('archived');
  const chips=[
    {k:'all',l:'Все',n:countCasesByStatus('all'),cls:''},
    {k:'new',l:'Новые',n:nNew,cls:'chip-new',hide:nNew===0},
    {k:'today',l:'Сегодня',n:nToday,cls:'chip-today',hide:nToday===0},
    {k:'week',l:'На неделе',n:nWeek,cls:'chip-week',hide:nWeek===0},
    {k:'active',l:'Активные',n:countCasesByStatus('active'),cls:''},
    {k:'decided',l:'Рассмотрено',n:countCasesByStatus('decided'),cls:''},
    {k:'archived',l:'Архив',n:nArchChip,cls:'',hide:nArchChip===0},
  ];
  const quickHtml=chips.filter(x=>!x.hide).map(x=>`<button class="chip-btn ${x.cls} ${st===x.k?'active':''}" onclick="setStatusFilter('${x.k}')">${x.l}<span class="chip-count">${x.n}</span></button>`).join('');
  const group=(label,buttons,extraClass='')=>`<div class="filter-group ${extraClass}"><span class="filter-group-label">${label}</span><div class="seg-ctrl">${buttons}</div></div>`;
  const roleButtons=(value,setter)=>`
    <button class="seg-btn ${value==='all'?'active':''}" onclick="${setter}('all')">Все</button>
    <button class="seg-btn ${value==='third_party'?'active':''}" onclick="${setter}('third_party')">3-е лицо</button>
    <button class="seg-btn ${value==='plaintiff'?'active':''}" onclick="${setter}('plaintiff')">Истец</button>
    <button class="seg-btn ${value==='defendant'?'active':''}" onclick="${setter}('defendant')">Ответчик</button>`;
  const stageGroupHtml=(value,setter,src,showAll=false)=>{
    const fiCount=src.filter(c=>stageGroup(c)==='first_instance').length;
    const apCount=src.filter(c=>stageGroup(c)==='appeal').length;
    const csCount=src.filter(c=>stageGroup(c)==='cassation').length;
    if(!showAll&&!fiCount&&!apCount&&!csCount)return '';
    let buttons=`<button class="seg-btn ${value==='all'?'active':''}" onclick="${setter}('all')">Все</button>`;
    if(showAll||fiCount)buttons+=`<button class="seg-btn ${value==='first_instance'?'active':''}" onclick="${setter}('first_instance')">1 инст.</button>`;
    if(showAll||apCount)buttons+=`<button class="seg-btn ${value==='appeal'?'active':''}" onclick="${setter}('appeal')">Апелляция</button>`;
    if(showAll||csCount)buttons+=`<button class="seg-btn ${value==='cassation'?'active':''}" onclick="${setter}('cassation')">Кассация</button>`;
    return group('Инстанция',buttons);
  };
  let segmentsHtml='';
  if(scope==='main'){
    const rl=document.getElementById('filter-role').value;
    const stg=document.getElementById('filter-stage').value;
    segmentsHtml=group('Роль',roleButtons(rl,'setRoleFilter'))
      +stageGroupHtml(stg,'setStageFilter',allCases);
  }else if(scope==='bank'){
    const control=document.getElementById('filter-bank-control').value;
    const src=bankCases.filter(c=>!caseArchived(c));
    const nAll=src.length;
    const nWrits=src.filter(c=>bankControlMatches(c,'writs')).length;
    const nAwait=src.filter(c=>bankControlMatches(c,'awaiting_writ')).length;
    const nInterim=src.filter(c=>bankControlMatches(c,'interim')).length;
    const buttons=`
      <button class="seg-btn ${control==='all'?'active':''}" onclick="setBankControlFilter('all')">Любой<span class="chip-count">${nAll}</span></button>
      <button class="seg-btn ${control==='writs'?'active':''}" onclick="setBankControlFilter('writs')">С ИЛ<span class="chip-count">${nWrits}</span></button>
      <button class="seg-btn ${control==='awaiting_writ'?'active':''}" onclick="setBankControlFilter('awaiting_writ')">Ждут ИЛ<span class="chip-count">${nAwait}</span></button>
      <button class="seg-btn ${control==='interim'?'active':''}" onclick="setBankControlFilter('interim')">Обеспечение<span class="chip-count">${nInterim}</span></button>`;
    segmentsHtml=group('Контроль',buttons,'filter-group-bank-control');
  }else{
    const mineSrc=mineDataset();
    const source=document.getElementById('filter-mine-source').value;
    const rl=document.getElementById('filter-mine-role').value;
    const stg=document.getElementById('filter-mine-stage').value;
    const nMain=mineSrc.filter(c=>!c._bankTrack).length;
    const nBank=mineSrc.filter(c=>c._bankTrack).length;
    const sourceButtons=`
      <button class="seg-btn ${source==='all'?'active':''}" onclick="setMineSourceFilter('all')">Все<span class="chip-count">${mineSrc.length}</span></button>
      <button class="seg-btn ${source==='main'?'active':''}" onclick="setMineSourceFilter('main')">Основные<span class="chip-count">${nMain}</span></button>
      <button class="seg-btn ${source==='bank'?'active':''}" onclick="setMineSourceFilter('bank')">Иски банка<span class="chip-count">${nBank}</span></button>`;
    segmentsHtml=group('Источник',sourceButtons)
      +group('Роль',roleButtons(rl,'setMineRoleFilter'))
      +stageGroupHtml(stg,'setMineStageFilter',mineSrc,true);
  }
  // Фильтр «Суд» — общий для всех трёх разделов, последней группой ряда 2.
  // Видимый select строится КОПИЕЙ опций скрытого #filter-court (источник
  // истины, наполняет populateFilterOptions) и обязан быть БЕЗ id: этот же
  // HTML уходит и в #chip-bar-segments, и в мобильную шторку — id дал бы
  // дубль. Синхронизация двух копий — атрибутом selected (renderChipBar
  // пересобирается на каждый applyFilters). Группа не через group(): тот
  // вшивает .seg-ctrl, а у select своя рамка .filter-select.
  const courtSel=document.getElementById('filter-court');
  if(courtSel&&(courtSel.options.length>2||courtSel.value!=='all')){
    const cv=courtSel.value||'all';
    const courtOpts=[...courtSel.options].map(o=>
      `<option value="${escHtml(o.value)}" title="${escHtml(o.title||'')}"${o.value===cv?' selected':''}>${escHtml(o.textContent)}</option>`).join('');
    const cvTitle=courtSel.selectedIndex>=0?(courtSel.options[courtSel.selectedIndex].title||''):'';
    segmentsHtml+=`<div class="filter-group filter-group-court"><span class="filter-group-label">Суд</span>`
      +`<select class="filter-select court-select" title="${escHtml(cvTitle)}" onchange="setCourtFilter(this.value)">${courtOpts}</select></div>`;
  }
  if(barQuick)barQuick.innerHTML=quickHtml;
  if(barSegments)barSegments.innerHTML=segmentsHtml;
  // Legacy-разметка (#chip-bar): склеиваем обратно с разделителем.
  if(barLegacy)barLegacy.innerHTML=quickHtml+`<span class="chip-divider"></span>`+segmentsHtml;
  // Мобильный bottom-sheet получает обе пачки в одном HTML
  // (там seg-ctrl растягивается через .sheet-body .seg-ctrl { flex-basis:100% }).
  const sheetBody=document.getElementById('filters-sheet-body');
  if(sheetBody)sheetBody.innerHTML=quickHtml+`<span class="chip-divider"></span>`+segmentsHtml;
  // Счётчик активных фильтров на мобильной кнопке
  const countEl=document.getElementById('filters-btn-count');
  if(countEl){
    let active=0;
    if(st&&st!=='all')active++;
    if(scope==='main'){
      if(document.getElementById('filter-role').value!=='all')active++;
      if(document.getElementById('filter-stage').value!=='all')active++;
    }else if(scope==='bank'){
      if(document.getElementById('filter-bank-control').value!=='all')active++;
    }else{
      if(document.getElementById('filter-mine-source').value!=='all')active++;
      if(document.getElementById('filter-mine-role').value!=='all')active++;
      if(document.getElementById('filter-mine-stage').value!=='all')active++;
    }
    const cat=document.getElementById('filter-category').value;
    if(cat&&cat!=='all')active++;
    const courtVal=document.getElementById('filter-court').value;
    if(courtVal&&courtVal!=='all')active++;
    if(active){countEl.textContent=active;countEl.style.display='inline-flex';}
    else countEl.style.display='none';
  }
}
function setStatusFilter(v){document.getElementById('filter-status').value=v;applyFilters();}
function setRoleFilter(v){document.getElementById('filter-role').value=v;applyFilters();}
function setStageFilter(v){document.getElementById('filter-stage').value=v;applyFilters();}
function setBankControlFilter(v){document.getElementById('filter-bank-control').value=v;applyFilters();}
function setMineSourceFilter(v){document.getElementById('filter-mine-source').value=v;applyFilters();}
function setMineRoleFilter(v){document.getElementById('filter-mine-role').value=v;applyFilters();}
function setMineStageFilter(v){document.getElementById('filter-mine-stage').value=v;applyFilters();}
function setCourtFilter(v){document.getElementById('filter-court').value=v;applyFilters();}
function setMineFilter(v){
  setDatasetView(v?'mine':(bankViewActive?'bank':'main'));
}
window.setMineFilter=setMineFilter;
// ★-кнопка тулбара/чипа = единый toggle: фильтр + дайджест + upcoming.
// Источник истины — filterMineActive; setDigestView лишь отражает его.
// До v98 чип читал _digestViewMode, а фильтр — filterMineActive, и они
// разъезжались: чип горел при неотфильтрованной таблице, а клик по нему
// лишь гасил подсветку (для фильтрации нужен был второй клик).
function toggleMobileMine(){
  setDatasetView(filterMineActive?(bankViewActive?'bank':'main'):'mine');
}
window.toggleMobileMine=toggleMobileMine;
function openFiltersSheet(){
  document.getElementById('filters-sheet').classList.add('open');
  document.getElementById('filters-sheet').setAttribute('aria-hidden','false');
  document.getElementById('filters-scrim').classList.add('open');
}
function closeFiltersSheet(){
  document.getElementById('filters-sheet').classList.remove('open');
  document.getElementById('filters-sheet').setAttribute('aria-hidden','true');
  document.getElementById('filters-scrim').classList.remove('open');
  applyPendingDataRefresh();
}
function resetFilters(){
  document.getElementById('filter-status').value='all';
  const scope=activeScope();
  if(scope==='main'){
    document.getElementById('filter-role').value='all';
    document.getElementById('filter-stage').value='all';
  }else if(scope==='bank'){
    document.getElementById('filter-bank-control').value='all';
  }else{
    document.getElementById('filter-mine-source').value='all';
    document.getElementById('filter-mine-role').value='all';
    document.getElementById('filter-mine-stage').value='all';
  }
  // Категория — тоже фильтр: до v132 «Сбросить» молча оставлял её активной
  // (видимого сеттера у неё нет, и юрист не мог понять, почему список неполон).
  document.getElementById('filter-category').value='all';
  document.getElementById('filter-court').value='all';
  // Раздел не сбрасываем: верхний переключатель — навигация, не фильтр.
  applyFilters();
}

/* ========== Counter ========== */
// Счётчик стоит в одной строке с капсулой картотек и подстраивается под
// остаток места (решение юриста 14.08.2026: «когда места хватает — писать
// развёрнуто»). Разметка несёт ВСЕ части сразу, а fitCounter выбирает
// самый подробный вариант, который влезает, отрезая по одной наименее
// ценной части. Порядок отсечения — от служебного к сути:
//   full  «Показано 1 из 166 дел · 61 в архиве · 3 в картотеке «Иски банка»»
//   lead  без «Показано»            (.tc-lead)
//   nouns без « дел»/« исков банка»  (.tc-wordy)
//   tails без архива/новых/кросса    (.tc-tail)
//   slash «1 / 166» вместо «1 из 166» (.tc-slash)
// Что отрезано, то не пропало: размер архива виден на чипе «Архив» в шторке
// фильтров, число кросс-совпадений — в заголовке группы прямо над делами.
const tcLead=s=>`<span class="tc-lead">${s}</span>`;
const tcWordy=s=>`<span class="tc-wordy">${s}</span>`;
const tcTail=s=>`<span class="tc-tail">${s}</span>`;
function crossCounterHtml(){
  if(!crossCount)return '';
  if(searchGroups.length===1){
    return tcTail(` · <strong>${crossCount}</strong> в разделе «${searchGroups[0].label}»`);
  }
  return tcTail(` · <strong>${crossCount}</strong> в других разделах`);
}
// ⚠️ «из» живёт в СВОЁМ классе, не в .tc-wordy: иначе ступень «убрать слова»
// уносила бы и разделитель, и счётчик читался как «1166».
const tcOf='<span class="tc-of"> из </span><span class="tc-slash"> / </span>';
function renderCounter(){
  const nNew=countCasesByStatus('new');
  const newText=nNew>0?tcTail(` · ${nNew} новых`):'';
  // «Мои» — объединённый watchlist двух картотек. Знаменатель не включает
  // новые дела без звезды и меняется на размер архива при выборе «Архив».
  if(mineModeOn()){
    const mineAll=mineDataset();
    const nArch=mineAll.filter(caseArchived).length;
    const nActive=mineAll.length-nArch;
    const archiveSelected=document.getElementById('filter-status').value==='archived';
    const total=archiveSelected?nArch:nActive;
    const archText=nArch>0&&!archiveSelected?tcTail(` · ${nArch} в архиве`):'';
    const свои=crossStartIdx();
    document.getElementById('table-counter').innerHTML=`${tcLead('Показано ')}<strong>${свои}</strong>${tcOf}<strong>${total}</strong>${tcWordy(' моих дел')}${newText}${archText}${crossCounterHtml()}`;
    fitCounter();
    return;
  }
  // Выдача текущего раздела — без глобального хвоста: другие разделы к её
  // знаменателю не относятся, поэтому идут отдельной припиской.
  const свои=crossStartIdx();
  const crossText=crossCounterHtml();
  // В режиме «Иски банка» знаменатель — АКТИВНЫЕ дела: после ленивой
  // догрузки архива bankCases прирастает архивными, и «из N» прыгал бы.
  // Размер архива до загрузки даёт archived_count из корня cases_bank.json
  // (bankArchivedMeta); старый снимок без меты — архив просто не упоминаем.
  if(bankViewActive){
    const nArch=bankArchiveLoaded?bankCases.filter(c=>c._bankArchived).length:bankArchivedMeta;
    const nActive=bankArchiveLoaded?bankCases.length-nArch:bankCases.length;
    const archText=bankArchiveLoading?tcTail(' · загрузка архива…'):(nArch>0?tcTail(` · ${nArch} в архиве`):'');
    document.getElementById('table-counter').innerHTML=`${tcLead('Показано ')}<strong>${свои}</strong>${tcOf}<strong>${nActive}</strong>${tcWordy(' исков банка')}${newText}${archText}${crossText}`;
    fitCounter();
    return;
  }
  // Знаменатель — АКТИВНЫЕ дела (зеркально bank-ветке выше): архив идёт
  // хвостом «· N в архиве», а не прячется внутри «из N». Инвариант обеих
  // картотек с v132, тот же в renderDatasetSwitch.
  const archText=archivedCount>0?tcTail(` · ${archivedCount} в архиве`):'';
  document.getElementById('table-counter').innerHTML=`${tcLead('Показано ')}<strong>${свои}</strong>${tcOf}<strong>${allCases.length-archivedCount}</strong>${tcWordy(' дел')}${newText}${archText}${crossText}`;
  fitCounter();
}

// Подгонка счётчика под остаток строки. Уровни отсекаются по одному, пока
// текст не влезет; на десктопе (полоса не липкая, ряд отдельный) уровень не
// ставится вовсе — там места вдоволь. Замер через scrollWidth требует
// white-space:nowrap у счётчика — оно стоит в CSS рядом с уровнями.
const _TC_LEVELS=['lead','nouns','tails','slash'];
function fitCounter(){
  const cnt=document.getElementById('table-counter');
  const bar=document.getElementById('list-bar');
  if(!cnt)return;
  cnt.removeAttribute('data-fit');
  if(!bar||!bar.classList.contains('is-sticky'))return;
  const sw=document.getElementById('dataset-switch');
  const gap=parseFloat(getComputedStyle(bar).columnGap)||10;
  const занято=(sw&&!sw.hidden)?sw.offsetWidth+gap:0;
  const подобрать=место=>{
    cnt.removeAttribute('data-fit');
    for(const уровень of _TC_LEVELS){
      if(cnt.scrollWidth<=место)return true;
      cnt.setAttribute('data-fit',уровень);
    }
    return cnt.scrollWidth<=место;
  };
  const место=bar.clientWidth-занято;
  cnt.classList.remove('is-squeezed');
  if(место>0&&подобрать(место))return;
  // Не влезло даже кратчайшей формой — на 320px капсула занимает почти всю
  // строку. Счётчик там просто не показываем (решение юриста 14.08.2026):
  // перенос на вторую строку удваивал высоту ЛИПКОЙ полосы ради цифры,
  // без которой можно жить. Класс снимается выше, до замера, — иначе
  // спрятанный счётчик мерился бы нулевой шириной и «влезал» всегда.
  cnt.classList.add('is-squeezed');
}

// Глобальный поиск (#search-cross-hint): текущий раздел остаётся первым, затем
// дела остальных разделов подмешиваются группами «Мои → Основные → Иски
// банка» (см. buildGlobalSearchTail). Переключаться руками не нужно.
// От прежней подсказки остался один экран — индикатор фоновой загрузки
// bank-списка: она идёт под тем же тройным гардом (паттерн
// enhanceDigestCaseLinks), ensureBankArchive/ensureBankEvents отсюда НЕ
// зовутся — глубина ленивой цепочки не растёт. _crossHintLoadFailed гасит
// повторные попытки после неудачной загрузки (loadBankDataset ошибку глотает,
// иначе каждый ввод в поиск ретраил бы мёртвую сеть).
function renderSearchCrossHint(){
  const box=document.getElementById('search-cross-hint');
  if(!box)return;
  const q=document.getElementById('search-input').value.toLowerCase();
  if(!q||q.length<CROSS_MIN_QUERY){box.hidden=true;return;}
  if(bankFileExists&&!bankLoaded&&!bankListLoading&&!_crossHintLoadFailed){
    box.hidden=false;
    box.innerHTML=`<span class="bridge-text">Проверяем раздел «Иски банка»…</span>`;
    loadBankDataset().then(()=>{
      if(!bankLoaded)_crossHintLoadFailed=true;
      // Поиск мог опустеть за время fetch — тогда пересчёт не нужен.
      if(document.getElementById('search-input').value)applyFilters();
    });
    return;
  }
  box.hidden=true;
}

/* ========== Table ========== */
const COLS=[
  {k:'caseNumber',   l:'Дело',      s:1,w:'240px'},
  {k:'court',        l:'Суд',       s:1,w:'130px',cls:'col-court'},
  {k:'parties',      l:'Стороны',   s:0},
  {k:'nextDate',     l:'Заседание', s:1,w:'140px'},
  {k:'state',        l:'Состояние', s:1,w:'220px'}
];

function emptyCasesCopy(){
  if(mineModeOn()&&bankListLoading){
    return {title:'Загружаем отслеживаемые дела…',detail:''};
  }
  if(mineModeOn()&&mineDataset().length===0){
    return {
      title:'Пока нет отслеживаемых дел',
      detail:'Поставьте звёздочку у нужного дела — оно появится здесь.'
    };
  }
  if(mineModeOn())return {title:'Нет моих дел, соответствующих фильтрам',detail:'Измените или сбросьте фильтры.'};
  if(activeDataset().length===0)return {title:'Картотека пока пуста',detail:'Ожидает загрузки дел.'};
  return {title:'Нет дел, соответствующих фильтрам',detail:''};
}

/* Иконки статусов (Lucide-style, outline) */
// Календарь — общая иконка ВСЕХ назначенных заседаний (scheduled/prep/prelim/
// main): у дела есть дата в календаре, а тип заседания несёт подпись бейджа.
const CALENDAR_ICON='<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round"><rect x="3" y="4" width="18" height="17" rx="2"/><path d="M16 2v4M8 2v4M3 10h18"/></svg>';
const STATUS_ICONS={
  active:     '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round"><circle cx="12" cy="12" r="9"/><path d="M12 7v5l3 2"/></svg>',
  scheduled:  CALENDAR_ICON,
  postponed:  '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round"><path d="M4 12h14M12 5l7 7-7 7"/></svg>',
  suspended:  '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round"><rect x="6" y="5" width="4" height="14"/><rect x="14" y="5" width="4" height="14"/></svg>',
  paused:     '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round"><rect x="6" y="5" width="4" height="14"/><rect x="14" y="5" width="4" height="14"/></svg>',
  awaiting:   '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round"><path d="M4 7l8 6 8-6M4 7v10a2 2 0 002 2h12a2 2 0 002-2V7M4 7l2-3h12l2 3"/></svg>',
  decided:    '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round"><path d="M12 3v18M5 8l7-5 7 5M3 14l4-6 4 6M13 14l4-6 4 6M3 14a4 4 0 008 0M13 14a4 4 0 008 0"/></svg>',
  // Возвращено — стрелка-разворот (иск/материал возвращён заявителю)
  returned:   '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round"><path d="M9 14L4 9l5-5M4 9h11a5 5 0 015 5v0a5 5 0 01-5 5H7"/></svg>',
  // Беседа / Предв-ое СЗ / Основное СЗ — ТОТ ЖЕ календарь, что у «Назначено»
  // (решение юриста 14.08.2026): это всё назначенные заседания, и иконка
  // говорит «в календаре есть дата», а какое именно заседание — говорит слово.
  // Прежний набор (диалог у беседы, календарь-с-галочкой у предварительного,
  // весы у основного) разводил родственные состояния сильнее, чем они
  // различаются, а весы вдобавок совпадали с иконкой «Рассмотрено».
  prep:       CALENDAR_ICON,
  prelim:     CALENDAR_ICON,
  main:       CALENDAR_ICON,
};
function statusIcon(ds){return STATUS_ICONS[ds]||STATUS_ICONS.awaiting;}

/* ========== Case view-model ==========
 * Computed один раз и переиспользуется в renderTable() и renderMobileCards().
 * VM возвращает plain-text значения; каждый renderer сам оборачивает их в DOM
 * (у десктопа и мобилки разная обвязка). */
function prepareCaseViewModel(c){
  const roleClass=c.sberbankRole==='plaintiff'?'plaintiff':c.sberbankRole==='defendant'?'defendant':'third';
  const ds=c.detailedStatus||'awaiting';
  const isFutureHearing=!!(c.nextDate&&dayDiff(c.nextDate,hearingTimezone(c))>=0);
  const resultPresent=!!(c.result&&c.result!=='pending');
  const resultIcon=RESULT_ICONS[c.result]||'';
  // Для результата 1-й инстанции (resultSource='fi': сама 1-я инст.,
  // awaiting_appeal, «исковый» словарь на апел. карточке) — собственный
  // набор лейблов («Удовлетворено», «Отказано», «Удовлетворено частично»),
  // который повторяет язык карточки суда. Окраска favorable/unfavorable
  // (зелёный/красный) считается отдельно в getResultFavor.
  const resultLabelFull=((c.resultSource||'appeal')==='fi'&&resultPresent)
    ?(FI_RESULT_LABELS[c.result]||c.result||'')
    :(RESULT_LABELS[c.result]||c.result||'');
  // В пилюлю идёт короткая форма (места мало), полная — в тултип и drawer.
  const resultLabel=((c.resultSource||'appeal')==='fi'&&resultPresent)
    ?(FI_RESULT_LABELS_SHORT[c.result]||resultLabelFull)
    :resultLabelFull;
  const resultBadgeCls=getResultBadgeClass(c);
  const favor=getResultFavor(c);
  // Передача судье — отдельный статус с датой события.
  // ⚠️ «дела|материалов»: суд пишет «Передача МАТЕРИАЛОВ судье» (19 дел трека,
  // 1 в основной картотеке), а прежний паттерн искал «передача дела судье» —
  // лейбл не рендерился НИ РАЗУ, все такие дела показывались «Не назначено».
  const transferToJudge=ds==='awaiting'&&/передача\s+(?:дела|материалов)\s+судье/i.test(c.lastEvent||'');
  // «Не назначено» описывает отсутствие события; юрист просил писать по факту —
  // «Поступило в суд» + дата поступления (решение 14.08.2026).
  // ⚠️ Два гарда, оба нужны. (1) Только 1-я инстанция: c.dateReceived — это
  // fi.filing_date, дата поступления ИСКА, и на карточке апелляции она
  // говорила бы о поступлении в апел. суд, чего в данных нет вовсе.
  // (2) Только когда колонка дат пуста: у дел с ПРОШЕДШИМ заседанием статус
  // тоже awaiting («следующее не назначено»), и справа стоит та самая
  // прошедшая дата — «Поступило в суд» рядом с ней читалось бы как дата
  // поступления (кейсы 33-5546/2026, 8Г-10733/2026).
  const arrivedInCourt=ds==='awaiting'&&!transferToJudge&&!!c.dateReceived
    &&!hasHearingDate(c)&&(stageGroup(c)==='first_instance'||(stageGroup(c)==='cassation'&&c._cs&&/^4Г-/i.test(c._cs.case_number||'')));
  const statusLabel=transferToJudge?'Передано судье'
    :arrivedInCourt?'Поступило в суд'
    :(STATUS_LABELS[ds]||ds);
  // Дата статуса — для дел БЕЗ даты заседания: «Передано судье», «Поступило в
  // суд», «Приостановлено», «Без движения». Едет в колонку дат (buildHearingHtml),
  // где у остальных дел стоит дата заседания: даты выстраиваются в один столбец
  // и в карточке, и в таблице. ⚠️ Только при пустом c.nextDate: у кассационного
  // «Без движения» есть суд. срок (suspended_until), и его «б/дв. до …» сильнее
  // даты самого события.
  let statusDate='';
  if(transferToJudge&&!hasHearingDate(c)&&c.lastEventDate)statusDate=formatDate(c.lastEventDate);
  else if(arrivedInCourt)statusDate=formatDate(c.dateReceived);
  else if((ds==='paused'||ds==='suspended')&&!hasHearingDate(c)&&c.lastEventDate)statusDate=formatDate(c.lastEventDate);
  else if(resultPresent&&!hasHearingDate(c)){
    const key=c._cs&&stageGroup(c)==='cassation'?'cs':c._ap&&c.stage!=='awaiting_appeal'?'ap':'fi';
    const resolved=stageResolvedDate(key,key==='cs'?c._cs:key==='ap'?c._ap:c._fi);
    if(resolved)statusDate=formatDate(resolved);
  }
  // Публикация акта: показываем только для решённых дел.
  let actLabel='',actNegative=false;
  if(resultPresent){
    if(c.hasPublishedActs)actLabel=c.actDate?'Акт '+formatDate(c.actDate):'Акт опубликован';
    else{actLabel='Акт не опубликован';actNegative=true;}
  }
  // Апеллянт среди сторон (для не-third). Совпадает для десктопа и мобилки.
  // На кассац. стадиях бейдж "Апеллянт" подавляем — там может появиться
  // отдельный "Кассатор" из cs.appellant_*. Сюда входят cassation_watch и
  // cassation_pending (где карточки 7kas ещё нет, но в 1-й инст. карточке
  // парсер мог уже найти кассатора и положить в cs.appellant_* предв.).
  const cassState=c.complaintTracking&&c.complaintTracking.cassation;
  const isCassStage=['cassation','awaiting_relink'].includes(c.stage)||
    (['cassation_watch','cassation_pending'].includes(c.stage)&&
     (!cassState||['active','resolving','needs_review'].includes(cassState.state)));
  // Для дел «Сбер — 3-е лицо» обе главные стороны не-банк — сторону подателя
  // жалобы определяем по процессуальному статусу (c.appellantSide/csSide),
  // а не по схеме «не-Сбер сторона».
  const plaintiffIsAppellant=!isCassStage&&(roleClass!=='third'
    ?((c.appellant==='bank'&&isSberbank(c.plaintiff))||(c.appellant==='other'&&!isSberbank(c.plaintiff)))
    :c.appellantSide==='plaintiff');
  const defendantIsAppellant=!isCassStage&&(roleClass!=='third'
    ?((c.appellant==='bank'&&isSberbank(c.defendant))||(c.appellant==='other'&&!isSberbank(c.defendant)))
    :c.appellantSide==='defendant');
  // Кассатор: симметрично с appellant — клеим бейдж по схеме «банк vs не-банк».
  // cassAppellantIsBank=true → бейдж на стороне, где Сбер; false → на не-Сбер
  // стороне. Без cassAppellant — бейджа нет (это покрывает cassation_watch без
  // данных). Edge case 8Г-7520/2026: cs.appellant="МТУ Росимущества" (не Сбер,
  // статус "ИСТЕЦ" по 1-й инст., но Сбер тоже истец) — берём по is_bank, не по
  // статусу, чтобы бейдж не уехал на Сбер.
  const csHasData=!!(c.cassAppellant||c.cassAppellantStatus);
  const csIsBank=c.cassAppellantIsBank===true;
  // Сторона кассатора: сперва статус (ИСТЕЦ/ОТВЕТЧИК), затем фолбэк «статус
  // читается прямо в строке стороны» (прокурор перечислен среди истцов —
  // кейс 33-30/2026). Не разрешился → '' (напр. «Третье лицо», 33-2022/2026).
  let csSide=appellantSideFromStatus(c.cassAppellantStatus);
  if(!csSide&&c.cassAppellantStatus){
    const st=c.cassAppellantStatus.toLowerCase();
    const inP=(c.plaintiff||'').toLowerCase().includes(st);
    const inD=(c.defendant||'').toLowerCase().includes(st);
    csSide=inP&&!inD?'plaintiff':inD&&!inP?'defendant':'';
  }
  // Не-third при кассаторе-не-банке: статус есть, но ни на сторону, ни в
  // строках сторон не читается (прокурор/заявитель/третье лицо) — бейдж
  // подавляем, иначе он ложно уедет на «не-Сбер» сторону (33-2022/2026).
  const csSideKnown=!c.cassAppellantStatus||!!csSide;
  const plaintiffIsCassator=isCassStage&&csHasData&&(roleClass!=='third'
    ?((csIsBank&&isSberbank(c.plaintiff))||(!csIsBank&&csSideKnown&&!isSberbank(c.plaintiff)))
    :(!csIsBank&&csSide==='plaintiff'));
  const defendantIsCassator=isCassStage&&csHasData&&(roleClass!=='third'
    ?((csIsBank&&isSberbank(c.defendant))||(!csIsBank&&csSideKnown&&!isSberbank(c.defendant)))
    :(!csIsBank&&csSide==='defendant'));
  return{
    roleClass,ds,isFutureHearing,
    resultPresent,resultIcon,resultLabel,resultLabelFull,resultBadgeCls,favor,
    statusLabel,statusDate,
    actLabel,actNegative,
    plaintiffIsAppellant,defendantIsAppellant,
    plaintiffIsCassator,defendantIsCassator,
    isCassStage,
  };
}

/* ===== Общие HTML-билдеры (desktop + mobile) ===== */
function buildFavorIcon(vm){
  return vm.favor==='favorable'?'<span style="color:var(--success);font-weight:700;">✓</span>':vm.favor==='unfavorable'?'<span style="color:var(--danger);font-weight:700;">✕</span>':`<span class="badge-icon">${vm.resultIcon}</span>`;
}
// Публикация акта в ряду метаданных: позитив — синяя метка «Акт 12.08» (это
// событие, у дела появился читаемый текст), негатив — тихая строчная метка
// «акт не опубликован» в тон соседнему «🌙 заочное» (отсутствие факта плашки
// не заслуживает; решение юриста 13.08.2026).
function buildActHtml(vm){
  if(!vm.actLabel)return '';
  return vm.actNegative
    ?'<span class="state-quiet">акт не опубликован</span>'
    :`<span class="badge-act">${vm.actLabel}</span>`;
}
function buildStageChips(c){
  // «Рассмотрение с начала» больше не чип — 🔄 встраивается в статус-бейдж
  // через buildStatusBadge(). Остаётся только заметный чип перехода апелляции.
  if(c.appealToFirstInstanceRules)
    return '<span class="badge badge-to-fi badge-compact" title="Апелляция перешла к рассмотрению дела по правилам производства в суде первой инстанции (ч.5 ст.330 ГПК)">⚠ по правилам 1-й инст.</span>';
  return '';
}
/* Бейдж статуса. Иконка — ВСЕГДА своя, по статусу (statusIcon).
 * ⚠️ До 14.08.2026 у дел с «рассмотрение начато с начала» её ВЫТЕСНЯЛ
 * эмодзи 🔄, и в столбце статусов два одинаковых «Отложено» выглядели
 * разными состояниями. Плюс эмодзи рисуется системным цветным шрифтом:
 * он не наследует цвет бейджа и на тёмной теме выпадал из палитры
 * (все остальные значки — inline-SVG на currentColor). Решение юриста:
 * убрать из бейджа совсем — сам факт виден в хронологии карточки дела
 * (событие «Рассмотрение дела начато с начала») и в title бейджа с датой.
 * Не возвращать эмодзи в бейджи: любой новый значок — inline-SVG. */
function buildStatusBadge(c,vm){
  const title=c.restartFromScratch
    ?` title="${c.restartDate?formatDate(c.restartDate)+' — ':''}рассмотрение дела начато с начала"`
    :'';
  return `<span class="badge badge-${vm.ds}"${title}>${statusIcon(vm.ds)}${vm.statusLabel}</span>`;
}
/* opts.compact — мобильная карточка (симметрично buildHearingHtml). Там
 * нейтральную заочность НЕ печатаем вовсе (решение юриста 13.08.2026):
 * карточка и так плотная, а признак остаётся в десктопной строке и в hero
 * drawer'а, который на телефоне и открывают. Особые состояния отмены
 * («Отмена заочного» / «Заочное отменено») в карточке ОСТАЮТСЯ — это риск
 * по конкретному делу, а не свойство решения. */
function buildStateHtml(c,vm,opts){
  const actHtml=buildActHtml(vm);
  const chips=buildStageChips(c);
  // Заочность — свойство решения, а не стадия дела: у решённого дела она едет
  // тихой меткой в ряду метаданных, у нерешённого (repair снял результат)
  // остаётся пилюлей. Так номер и «1 инст.» остаются чистой шапкой, а под
  // результатом не встаёт вторая пилюля-конкурент.
  // Особые состояния («Отмена заочного» / «Заочное отменено») проходят тем же
  // хелпером пилюлями в обеих ветках — цвет там и есть сигнал риска.
  const defaultHtml=defaultJudgmentBadgeHtml(c,{skipNeutral:vm.resultPresent});
  if(vm.resultPresent){
    const favorIcon=buildFavorIcon(vm);
    // Ряд метаданных: цветная пилюля особого состояния впереди, за ней тихие
    // метки заочности и публикации акта.
    const djQuiet=(opts&&opts.compact)?'':defaultJudgmentQuietHtml(c);
    const decisionMeta=[defaultHtml,djQuiet,actHtml].filter(Boolean).join('');
    // Тултип пилюли — полная формулировка исхода: в самой пилюле она сокращена
    // (FI_RESULT_LABELS_SHORT), и полная форма обязана остаться под рукой.
    const resTitle=vm.resultLabelFull!==vm.resultLabel
      ?` title="${escHtml(vm.resultLabelFull)}"`:'';
    // .res-body — один flex-элемент на всю начинку пилюли: без обёртки
    // разрешённый перенос (см. .cell-state > .badge в styles.css) отрывал
    // галочку от текста и «✓ / Удовл-но / частично» вставало тремя строками.
    return `<div class="cell-state"><span class="badge ${vm.resultBadgeCls}"${resTitle}><span class="res-body">${favorIcon} ${vm.resultLabel}</span></span>${chips?`<span class="state-sub">${chips}</span>`:''}${decisionMeta?`<span class="state-sub state-decision-meta">${decisionMeta}</span>`:''}</div>`;
  }
  return `<div class="cell-state">${buildStatusBadge(c,vm)}${chips?`<span class="state-sub">${chips}</span>`:''}${defaultHtml?`<span class="state-sub state-decision-meta">${defaultHtml}</span>`:''}</div>`;
}
// Есть ли у дела дата для колонки дат. ⚠️ Голого c.nextDate мало: он бывает
// заполнен при метке, которую колонка не печатает («Решение», «Приостановлено»
// и пр.), и такие дела остаются с пустой колонкой. Общий предикат нужен, чтобы
// prepareCaseViewModel (дата статуса) и buildHearingHtml (сама колонка) видели
// одно и то же: разъедься они — дата статуса встала бы рядом с датой заседания.
const HEARING_DATE_LABELS=['Заседание','Отложено до','Без движения до','Рассмотрение'];
function hasHearingDate(c){
  return !!(c&&c.nextDate&&HEARING_DATE_LABELS.includes(c.nextDateLabel));
}
/* ── «Ключевые даты» drawer'а: дата решения и строка заседания (03.09.2026) ──
 * Дата под строкой «Решение»/«Рассмотрено»/«Определение». Раньше drawer брал
 * event_date — дату ПОСЛЕДНЕЙ строки движения любого рода («Дело сдано в
 * отдел», «Изготовлено мотивированное решение», «Копия заочного
 * возвратилась»), и у 48 из 52 решённых дел основной картотеки (120 из 188 у
 * трека) под «Решение» стояла чужая дата, а настоящая дата решения читалась
 * строкой выше как «Последнее заседание».
 * fi: замороженная decision_date → hearing_date (заседание, на котором
 * вынесено решение; у решённого дела или уже прошедшее — будущую дату сюда
 * не пускаем) → event_date (записи без заседания вовсе — возврат на стадии
 * принятия). ap: заседание рассмотрения — у блока апелляции decision_date
 * нет, а event_date там «Передано в экспедицию». cs: decision_date. */
function stageResolvedDate(stageKey,block){
  const b=block||{};
  if(stageKey==='cs')return parseDate(b.decision_date||'')||'';
  if(stageKey==='ap')return parseDate(b.hearing_date||'')||parseDate(b.event_date||'')||'';
  if(FI_RULING_RESULTS.includes(normalizeResult(b.result||'')))return parseDate(b.termination_date||'')||'';
  const dd=parseDate(b.decision_date||'');
  if(dd)return dd;
  const hd=parseDate(b.hearing_date||'');
  const decided=String(b.status||'').trim().toLowerCase()==='решено';
  if(hd&&(decided||dayDiff(hd)<=0))return hd;
  return parseDate(b.event_date||'')||'';
}
// Подпись строки: кассация — всегда «Определение», апелляция — «Рассмотрено»,
// 1-я инст. — «Решение», но процессуальные завершения (возврат, прекращение,
// снятие, без рассмотрения, присоединение) — «Определение»: это не решение
// по существу, а под «Решением» печаталась дата передачи по подсудности.
const FI_RULING_RESULTS=['returned','dismissed','withdrawn','unconsidered','merged','transferred'];
function resolvedRowLabel(stageKey,block){
  if(stageKey==='cs')return 'Определение';
  if(stageKey==='ap')return 'Рассмотрено';
  return FI_RULING_RESULTS.includes(normalizeResult((block||{}).result||''))?'Определение':'Решение';
}
// Строка заседания. Решённое дело: заседание, на котором вынесено решение,
// совпадает со строкой «Решение» — второй строкой его не печатаем (решение
// юриста 03.09.2026); остаётся только заседание ПОСЛЕ решения (судебные
// расходы, индексация) или без даты — ничего. Нерешённое с ПРОШЕДШЕЙ датой:
// «Заседание» читалось как назначенное, а это последнее состоявшееся, и
// нового суд не назначал (hearing_date — последнее session-событие карточки).
function hearingRowState(o){
  const kdNext=(o&&o.kdNext)||'',label=(o&&o.kdNextLabel)||'';
  if(o&&o.kdResultPresent){
    if(!kdNext||(o.resolvedDate&&kdNext===o.resolvedDate))return {show:false,label:'',note:'',prefix:''};
    return {show:true,label:'Последнее заседание',note:'',prefix:''};
  }
  const d=kdNext?dayDiff(kdNext,o&&o.timezone):null;
  if(d!==null&&d<0&&HEARING_DATE_LABELS.includes(label)&&label!=='Без движения до'){
    return {show:true,label:'Последнее заседание',note:'следующее не назначено',prefix:''};
  }
  const prefix=label==='Отложено до'?'отл. до ':label==='Без движения до'?'б/дв. до ':'';
  return {show:true,label:'Заседание',note:'',prefix:prefix};
}
function buildHearingHtml(c,vm,opts){
  if(!hasHearingDate(c)){
    // Даты заседания нет — но у «Передано судье» / «Поступило в суд» /
    // «Приостановлено» / «Без движения» есть дата самого события (решение
    // юриста 14.08.2026: бейдж без даты не говорит, вчера это было или
    // полгода назад). Печатаем её приглушённо (.status-date), чтобы дата
    // статуса не читалась как назначенное заседание.
    if(vm&&vm.statusDate)return `<div class="cell-hearing"><span class="status-date">${vm.statusDate}</span></div>`;
    // Прочерк — только в десктопной таблице (пустая ячейка колонки); в
    // мобильной карточке он выглядел потерянным минусом справа от статуса.
    return (opts&&opts.compact)?'':'<span class="cell-empty">—</span>';
  }
  const timezone=hearingTimezone(c);
  const d=dayDiff(c.nextDate,timezone);
  let pCls='';
  if(d===0||d===1)pCls='hearing-today';
  else if(d!==null&&d>1&&d<=7)pCls='hearing-soon';
  else if(d!==null&&d<0)pCls='hearing-past';
  const dateStr=formatDate(c.nextDate);
  // Время показываем для всех «живых» статусов с назначенной датой —
  // включая Отложено и Без движения: бейдж сообщает статус, а юристу
  // важно увидеть конкретный час следующего заседания.
  const timeAllowed=['scheduled','prep','prelim','main','postponed','suspended'].includes(vm.ds);
  const zone=hearingZoneLabel(c);
  const timeStr=(timeAllowed&&c.hearingTime)?escHtml(c.hearingTime):'';
  const zoneHtml=timeStr&&zone?`<small class="hearing-zone">${escHtml(zone)}</small>`:'';
  const rel=relativeDateText(c.nextDate,timezone);
  let rCls='';
  if(d===0)rCls='today';
  else if(d!==null&&d>0&&d<=7)rCls='soon';
  // Для «Без движения» — префикс «б/дв. до» в самой дате, чтобы голая дата
  // не выглядела как заседание (дублирование с бейджем намеренное — без префикса
  // юрист путается, см. дело 8Г-6864/2026). Для «Отложено до» оставляем без префикса.
  const prefix=c.nextDateLabel==='Без движения до'?'б/дв. до ':'';
  const compact=!!(opts&&opts.compact);
  if(compact){
    // Мобильная карточка: «<дата> в <время>» одной строкой, БЕЗ относительной
    // метки («ср», «завтра», «через 2 дня») — решение юриста 28.07.2026:
    // срочность и так видна цветом даты (hearing-today/soon).
    const dateLine=timeStr?`${dateStr} в ${timeStr}`:dateStr;
    return `<div class="cell-hearing"><span class="hearing-primary ${pCls}">${prefix}${dateLine}</span>${zoneHtml}</div>`;
  }
  // Десктоп-таблица: три строки — дата, время, относительная метка справа.
  const relRow=rel?`<span class="hearing-relative ${rCls}">${rel}</span>`:'';
  const timeRow=timeStr?`<span class="hearing-time ${pCls}">${timeStr}</span>`:'';
  return `<div class="cell-hearing"><span class="hearing-primary ${pCls}">${prefix}${dateStr}</span>${timeRow}${zoneHtml}${relRow}</div>`;
}

function renderTable(){
  document.getElementById('table-head').innerHTML='<tr>'+COLS.map(c=>{
    const sorted=sortField===c.k,arrow=sorted?(sortDir==='asc'?'▲':'▼'):'';
    const cls=[sorted?'sorted':'',c.s?'sortable':'',c.cls||''].filter(Boolean).join(' ');
    const oc=c.s?`onclick="toggleSort('${c.k}')"`:'';
    const ws=c.w?`style="width:${c.w};"`:'';
    return`<th class="${cls}" ${oc} ${ws}>${c.l}${arrow?`<span class="sort-icon">${arrow}</span>`:''}</th>`;
  }).join('')+'</tr>';

  if(!filteredCases.length){
    const empty=emptyCasesCopy();
    document.getElementById('table-body').innerHTML=`<tr><td colspan="${COLS.length}" class="empty-state"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.5"><path d="M22 19a2 2 0 01-2 2H4a2 2 0 012-2V5a2 2 0 012-2h5l2 3h9a2 2 0 012 2z"/></svg><p>${empty.title}</p>${empty.detail?`<span>${empty.detail}</span>`:''}</td></tr>`;
    return;
  }

  let html='';
  let prevGroup=null;
  filteredCases.slice(0,renderLimit).forEach((c,idx)=>{
    const vm=prepareCaseViewModel(c);
    const isNew=isNewCase(c);
    const isUnread=isNew&&!isCaseRead(c);
    const expanded=c.caseNumber===activeCaseNumber;
    const focused=idx===focusedRowIdx;
    const accent=rowAccent(c);
    const rowClass=['row-clickable',isNew?'row-new':'',expanded?'row-expanded':'',focused?'row-focus':'',accent].filter(Boolean).join(' ');

    // Глобальный поисковый хвост разбит на отдельные группы. Внутри них
    // обычная relevance-группировка подавлена — заголовок раздела важнее.
    const searchGroup=searchGroupAt(idx);
    if(searchGroup){
      html+=`<tr class="group-header cross-group"><td colspan="${COLS.length}"><span class="group-dot"></span>Раздел «${searchGroup.label}» (${searchGroup.count})</td></tr>`;
    }
    // Разделители групп при relevance-sort: новые → с датой → без даты → рассмотренные → архив
    if(sortField==='relevance'&&idx<crossStartIdx()){
      const archived=caseArchived(c);
      const grp=isUnread?'new':archived?'archive':(c.status==='decided'||c.status==='returned')?'decided':c.nextDate?'upcoming':'awaiting';
      if(grp!==prevGroup){
        if(grp==='new'){html+=`<tr class="group-header"><td colspan="${COLS.length}"><span class="group-dot"></span>Новые дела (${filteredCases.slice(0,crossStartIdx()).filter(x=>isNewCase(x)&&!isCaseRead(x)).length})</td></tr>`;}
        else if(grp==='upcoming'&&prevGroup){html+=`<tr class="group-header"><td colspan="${COLS.length}" style="color:var(--slate-500);"><span class="group-dot" style="background:var(--info);"></span>С назначенной датой</td></tr>`;}
        else if(grp==='awaiting'&&prevGroup){html+=`<tr class="group-header"><td colspan="${COLS.length}" style="color:var(--slate-500);"><span class="group-dot" style="background:var(--slate-300);"></span>Поступили, дата не назначена</td></tr>`;}
        else if(grp==='decided'&&prevGroup){html+=`<tr class="group-header"><td colspan="${COLS.length}" style="color:var(--slate-500);"><span class="group-dot" style="background:var(--slate-400);"></span>Рассмотренные</td></tr>`;}
        else if(grp==='archive'&&prevGroup){html+=`<tr class="group-header"><td colspan="${COLS.length}" style="color:var(--slate-500);"><span class="group-dot" style="background:var(--slate-300);"></span>Архив</td></tr>`;}
        prevGroup=grp;
      }
    }

    // Highlight Sberbank in parties + appellant/cassator badge inline.
    // На кассац. стадиях бейдж "Апеллянт" подавлён (см. prepareCaseViewModel),
    // вместо него — "Кассатор" из cs.appellant_*; вместе они не встречаются,
    // поэтому гамма у них ОДНА (графит, styles.css) — различает слово.
    // ⚠️ Не возвращать им цветную заливку: холодные цвета заняты стадиями,
    // тёплые — состояниями (см. комментарий у шкалы стадий в styles.css).
    const appBadge=' <span class="badge badge-appellant badge-compact">Апеллянт</span>';
    const cassBadge=' <span class="badge badge-cassator badge-compact">Кассатор</span>';
    const plaintiffHtml=highlightSberbank(shortParty(c.plaintiff))
      +(vm.plaintiffIsAppellant?appBadge:'')
      +(vm.plaintiffIsCassator?cassBadge:'');
    const defendantHtml=highlightSberbank(shortParty(c.defendant))
      +(vm.defendantIsAppellant?appBadge:'')
      +(vm.defendantIsCassator?cassBadge:'');

    const newBadge=isUnread?'<span class="badge-new">Новое</span>':'';
    const archived=viewArchived(c)?'<span class="badge-archived">Архив</span>':'';
    const stageBadge=stageBadgeHtml(c);
    const pendingBadge=pendingAppealBadge(c);

    const hearingHtml=buildHearingHtml(c,vm);
    const stateHtml=buildStateHtml(c,vm);

    // ===== Hover-actions =====
    // Звёздочка вынесена из .row-actions: тот блок прячется через opacity:0
    // и появляется только по hover/focus, а звёздочка должна быть всегда
    // видна (иначе отметить дело без mouseover не получится).
    const watch=watchBtnHtml(c);
    const actions=`<span class="row-actions">`+
      (c.link?`<button class="row-action-btn" title="Открыть на сайте суда" onclick="event.stopPropagation();window.open('${escHtml(c.link).replace(/'/g,'&#39;')}','_blank')"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round"><path d="M18 13v6a2 2 0 01-2 2H5a2 2 0 01-2-2V8a2 2 0 012-2h6"/><polyline points="15 3 21 3 21 9"/><line x1="10" y1="14" x2="21" y2="3"/></svg></button>`:'')+
      `<button class="row-action-btn" title="Скопировать номер" onclick="event.stopPropagation();copyCaseNumber(this,'${escHtml(c.caseNumber).replace(/'/g,'&#39;')}')"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round"><rect x="9" y="9" width="13" height="13" rx="2"/><path d="M5 15H4a2 2 0 01-2-2V4a2 2 0 012-2h9a2 2 0 012 2v1"/></svg></button>`+
    `</span>`;

    const rc=vm.roleClass;
    const caseNumEsc=escHtml(c.caseNumber);
    const drawerIdEsc=escHtml(caseCanonId(c)).replace(/'/g,'&#39;');
    // Срок возражений — сразу после «Обжалуется»: это дедлайн, он важнее
    // принадлежности к треку и статуса листа.
    const metaBadges = [stageBadge, pendingBadge, objectionsBadgeHtml(c), writBadgeHtml(c), awaitingWritBadgeHtml(c), writWaivedBadgeHtml(c), newBadge, archived].filter(Boolean).join('');
    // Дело часто приходит как «2-857/2026 (2-7073/2025;)» — основной номер +
    // старый/связанный в скобках. Раскладываем на две строки, чтобы первая
    // строка была короткой: «осн.номер | бейдж», вторая — «(доп.номер)».
    const subMatch = c.caseNumber.match(/^([^(]+?)\s*(\([^)]*\)\s*;?)$/);
    const caseMain = subMatch ? subMatch[1].trim() : c.caseNumber;
    const caseSub = subMatch ? subMatch[2].trim() : '';
    const caseMainEsc = escHtml(caseMain);
    const caseSubEsc = escHtml(caseSub);
    // Если sub есть — actions переезжают на 2-ю строку рядом с (доп.номером);
    // если sub нет — actions остаются в 1-й строке справа от бейджа.
    const topActions = caseSub ? '' : actions;
    const subRow = caseSub
      ? `<span class="case-sub-row"><span class="case-sub">${caseSubEsc}</span>${actions}</span>`
      : '';
    html+=`<tr class="${rowClass}" data-idx="${idx}" data-case="${drawerIdEsc}" onclick="openDrawer('${drawerIdEsc}')">
      <td><div class="case-number">${watch}<div class="case-num-stack"><span class="case-row-top"><span class="case-main" title="${caseNumEsc}">${caseMainEsc}</span>${metaBadges}${topActions}</span>${subRow}</div></div></td>
      <td class="col-court"><div class="cell-court" title="${escHtml(courtTitle(c))}">${escHtml(courtLabel(c))||'<span class="cell-empty">—</span>'}</div></td>
      <td><div class="parties-col"><span><span class="party-tag">И</span><span class="party-name">${plaintiffHtml}</span></span><span><span class="party-tag">О</span><span class="party-name">${defendantHtml}</span></span>${rc==='third'?'<span><span class="badge badge-third badge-compact">Сбер 3-е лицо</span>'+(vm.isCassStage?(c.cassAppellantIsBank?cassBadge:''):(c.appellant==='bank'?appBadge:''))+'</span>':''}</div></td>
      <td>${hearingHtml}</td>
      <td>${stateHtml}</td>
    </tr>`;
  });
  html+=showMoreRowHtml('table');
  document.getElementById('table-body').innerHTML=html;
  observeShowMore();
}

/* ========== Пагинация рендера ========== */
// Кнопка «Показать ещё» под последней строкой + автодозагрузка по скроллу
// (IntersectionObserver с запасом 600px — обычно кнопку не видно, список
// дорастает сам; кнопка — фолбэк для старых браузеров и явного клика).
function showMoreRowHtml(kind){
  const rest=filteredCases.length-renderLimit;
  if(rest<=0)return '';
  const btn=`<button class="show-more-btn" type="button" onclick="showMoreRows()">Показать ещё ${Math.min(rest,RENDER_CHUNK)} из ${rest}</button>`;
  return kind==='table'
    ?`<tr class="show-more-row"><td colspan="${COLS.length}">${btn}</td></tr>`
    :`<div class="show-more-wrap">${btn}</div>`;
}
function showMoreRows(){
  if(renderLimit>=filteredCases.length)return;
  renderLimit+=RENDER_CHUNK;
  renderTable();renderMobileCards();
}
window.showMoreRows=showMoreRows;
let _showMoreObserver=null;
function observeShowMore(){
  if(!('IntersectionObserver' in window))return;
  if(!_showMoreObserver){
    _showMoreObserver=new IntersectionObserver(entries=>{
      if(entries.some(e=>e.isIntersecting))showMoreRows();
    },{rootMargin:'600px 0px'});
  }
  _showMoreObserver.disconnect();
  document.querySelectorAll('.show-more-btn').forEach(el=>_showMoreObserver.observe(el));
}

function copyCaseNumber(btn,num){
  try{
    navigator.clipboard.writeText(num);
    btn.classList.add('copied');
    setTimeout(()=>btn.classList.remove('copied'),900);
  }catch(e){console.warn('Copy failed',e);}
}
/* Кнопка «скопировать» с тем же SVG и той же обраткой `.copied`, что у
 * hover-действий таблицы — но видимая всегда (в drawer'е hover'а нет, а на
 * телефоне это единственный вменяемый способ перенести номер в заявление). */
function copyBtnHtml(value,title,cls){
  return `<button class="${cls||''} copy-btn" title="${escHtml(title||'Скопировать')}" aria-label="${escHtml(title||'Скопировать')}" onclick="event.stopPropagation();copyCaseNumber(this,'${escHtml(value).replace(/'/g,'&#39;')}')"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round"><rect x="9" y="9" width="13" height="13" rx="2"/><path d="M5 15H4a2 2 0 01-2-2V4a2 2 0 012-2h9a2 2 0 012 2v1"/></svg></button>`;
}

/* ========== Drawer ========== */
function findCaseIdx(num){return filteredCases.findIndex(x=>x.caseNumber===num||caseCanonId(x)===num);}

// Поиск дела по номеру в активном датасете (bank-режим → иски банка),
// с фолбэком на второй датасет — drawer работает в обоих режимах.
function findCaseByNumber(num){
  const match=list=>list.find(x=>x.caseNumber===num||caseCanonId(x)===num);
  const visible=match(filteredCases);
  if(visible)return visible;
  const primary=mineModeOn()?combinedDataset():(bankViewActive?bankCases:allCases);
  const secondary=mineModeOn()?[]:(bankViewActive?allCases:bankCases);
  return match(primary)||match(secondary);
}

function openDrawer(caseNumber){
  const c=findCaseByNumber(caseNumber);
  if(!c)return;
  activeCaseNumber=c.caseNumber;
  markCaseRead(c);
  // Вкладка по умолчанию — та инстанция, где по текущей стадии идёт движение,
  // а НЕ самая старшая открытая. Раньше апелляция побеждала всегда, когда её
  // карточка есть; с пер-инстанционной хронологией это прятало бы живые
  // события: у 58 дел в cassation_watch/cassation_pending апелляция уже
  // отработана, а касс. жалобу ждём в карточке 1-й инстанции
  // (should_parse_fi_card). Если нужной карточки нет — откатываемся на любую
  // имеющуюся; если нет вообще ничего (legacy CSV) — null, и рендер уйдёт
  // в общий блок «Суд и состав».
  const hasFi=!!(c._fi&&c._fi.case_number);
  const hasAp=!!(c._ap&&c._ap.case_number);
  const hasCs=!!(c._cs&&c._cs.case_number);
  const предпочтение=isCassationStage(c)?['cs','ap','fi']
    :c.stage==='appeal'?['ap','cs','fi']
    :['fi','ap','cs'];
  const естьВкладка={fi:hasFi,ap:hasAp,cs:hasCs};
  drawerStage=предпочтение.find(s=>естьВкладка[s])||null;
  const idx=findCaseIdx(caseCanonId(c));
  if(idx>=0)focusedRowIdx=idx;
  renderDrawer(c);
  // Трек «Иски банка»: хроника (events) лежит в отдельном ленивом файле —
  // тянем при первом открытии drawer и перерисовываем, если дело ещё открыто.
  if(bankEventsPending(c)){
    ensureBankEvents(c).then(()=>{
      if(activeCaseNumber===c.caseNumber)renderDrawer(c);
    });
  }
  document.getElementById('drawer').classList.add('open');
  document.getElementById('drawer').setAttribute('aria-hidden','false');
  document.getElementById('drawer-scrim').classList.add('open');
  renderTable();
}

function closeDrawer(){
  activeCaseNumber=null;
  document.getElementById('drawer').classList.remove('open');
  document.getElementById('drawer').setAttribute('aria-hidden','true');
  document.getElementById('drawer-scrim').classList.remove('open');
  renderTable();
  // Фоновое обновление, отложенное на время открытого drawer.
  applyPendingDataRefresh();
}

function drawerNav(dir){
  if(!activeCaseNumber)return;
  const idx=findCaseIdx(activeCaseNumber);
  if(idx<0)return;
  const next=idx+dir;
  if(next<0||next>=filteredCases.length)return;
  openDrawer(filteredCases[next].caseNumber);
}

function setDrawerStage(s){
  if(drawerStage===s)return;
  drawerStage=s;
  const c=findCaseByNumber(activeCaseNumber);
  if(c)renderDrawer(c);
}

/* Консервативное выщипывание однозначных кусков из legacy-склейки.
 * text — ячейки строки таблицы суда, склеенные через «. » (дата события в
 * склейку не входит — она в e.date; пустые ячейки пропущены): Наименование ·
 * Время · Место · Результат · Основание · Примечание · Дата размещения.
 * Наивный split по «. » НЕДОПУСТИМ: наименование содержит «ст. 152»,
 * «предв. суд.» и т.п. Выщипываем ТОЛЬКО опознаваемое точно:
 *   время     — точная подстрока известного e.time (не регэксп-угадывание);
 *   размещено — один хвостовой сегмент «. dd.mm.yyyy» (ячейка одна, даты
 *               раньше по тексту — содержимое, их не трогаем);
 *   место     — сегмент СРАЗУ после выщипнутого времени и только по узкому
 *               whitelist «Зал [судебного заседания] [№] N» / «Кабинет N»;
 *               места вида «зал/этаж/телефон» с точками внутри не пилим —
 *               целиком остаются в имени.
 * Весь остаток — в имя ЦЕЛИКОМ, без дальнейших split'ов. Инвариант: каждый
 * выщип снимает ровно сегмент + один разделитель «. » (len+2), ни один
 * содержательный символ не теряется (запрет юриста, тот же, что охраняет
 * test_clean_timeline_text_removed). Поведенческий тест:
 * scripts/tests/test_frontend_timeline.py::test_peel_legacy_text_behaviour. */
function peelLegacyText(text,time){
  const r={имя:text||'',время:'',место:'',размещено:''};
  if(!r.имя)return r;
  let после=-1; // позиция в имени сразу после выщипнутого времени (для места)
  if(time){
    const mid='. '+time+'. ';
    const i=r.имя.indexOf(mid);
    if(i>=0){ // «…заседание. 14:00. Зал…» — сшиваем соседние ячейки через «. »
      r.имя=r.имя.slice(0,i)+'. '+r.имя.slice(i+mid.length);
      r.время=time;после=i+2;
    }else if(r.имя.startsWith(time+'. ')){ // время в начале (ячейка имени пуста)
      r.имя=r.имя.slice(time.length+2);
      r.время=time;после=0;
    }else if(r.имя.endsWith('. '+time)&&r.имя.length>time.length+2){
      r.имя=r.имя.slice(0,-(time.length+2)); // время в конце, ячеек после нет
      r.время=time;
    } // время не нашлось точной подстрокой (или text===time) — не трогаем
  }
  const m=r.имя.match(/\. (\d{2}\.\d{2}\.\d{4})$/);
  if(m&&r.имя.length>m[0].length){ // после отщипа имя не должно опустеть
    r.размещено=m[1];
    r.имя=r.имя.slice(0,-m[0].length);
  }
  if(после>=0&&после<r.имя.length){
    const хвост=r.имя.slice(после);
    const кон=хвост.indexOf('. ');
    const кандидат=кон<0?хвост:хвост.slice(0,кон);
    if(/^(Зал(\s+судебного\s+заседания)?|Кабинет)\s*№?\s*\d+$/i.test(кандидат)){
      const остаток=кон<0
        ?r.имя.slice(0,Math.max(0,после-2)) // место было хвостом — снять «. » перед ним
        :r.имя.slice(0,после)+r.имя.slice(после+кандидат.length+2);
      if(остаток){r.место=кандидат;r.имя=остаток;}
    }
  }
  return r;
}

/* Единая нормализация события хронологии. В данных сосуществуют три формата,
 * и это навсегда: карточки дел в стадиях appeal/cassation/awaiting_relink
 * больше не перепарсиваются (should_parse_fi_card), а архив не парсится вовсе.
 *   структурный {name,date,time,place,result_event,ground,note,posted_at}
 *               — кассация 7kas уже сегодня, карточки 1-й инст./апелляции
 *                 по мере перепарсивания;
 *   legacy      {date,time,text} — все ячейки строки склеены через «. »;
 *   урезанный   {date,text}      — «Движение жалобы», времени там нет в принципе.
 * Различаем ПО НАЛИЧИЮ ключа name, а не по флагу версии: в одном drawer одного
 * дела активная вкладка может быть структурной, а замороженная — legacy. */
function normalizeTlEvent(e){
  if(!e||!e.date)return null;   // отсекает и строки-шапки таблицы (у них пустая date)
  if(e.name){
    return {date:e.date,имя:e.name,время:e.time||'',место:e.place||'',
            результат:e.result_event||'',основание:e.ground||'',
            примечание:e.note||'',размещено:e.posted_at||'',legacy:false};
  }
  const текст=e.text||'';
  if(!текст)return null;
  // Время лежит И в e.time, И внутри склеенного text — потому в мету нельзя
  // положить e.time напрямую (задублировалось бы). peelLegacyText выщипывает
  // его (и дату размещения, и зал) ИЗ text по точному совпадению и кладёт в
  // те же слоты, что у структурных событий. Без потерь: остаток целиком в
  // имени, инвариант «ни один символ не теряется» держит поведенческий тест.
  const p=peelLegacyText(текст,e.time||'');
  return {date:e.date,имя:p.имя,время:p.время,место:p.место,результат:'',
          основание:'',примечание:'',размещено:p.размещено,legacy:true};
}

/* Собрать события для timeline. `стадия` ('fi'|'ap'|'cs') ограничивает
 * хронологию одной инстанцией; null — общий список по всем (дела без вкладок
 * и legacy-CSV). */
function buildTimeline(c,стадия){
  const items=[];
  const fi=c._fi||{};
  const ap=c._ap||{};
  const cs=c._cs||{};
  const classifyKind=(t)=>/отмен/i.test(t)?'danger'
    :/оставлен.{0,5}без.{0,5}измен|удовлетвор|решен/i.test(t)?'success'
    :/возвращен/i.test(t)?'danger'
    :/оставлен.{0,5}без.{0,5}движени|срок\s+для/i.test(t)?'pause'
    :/приостановлен/i.test(t)?'pause'
    :'info';
  // Событие хронологии. Префикс («Апел. жалоба» / «Касс. жалоба») попадает
  // в имя, чтобы во вкладке 1-й инстанции было видно, к чему относится
  // «Установлен срок для возражений» и т.п.
  const pushEvents=(arr,префикс)=>{
    if(!Array.isArray(arr))return;
    arr.forEach(e=>{
      const n=normalizeTlEvent(e);
      if(!n)return;
      // Окраску точки считаем от ВСЕХ смысловых полей: маркеры «отменено»,
      // «удовлетворено», «приостановлено» лежат в колонках «Результат
      // события» / «Основание», а не в наименовании. Классификация только
      // по имени обесцветила бы весь таймлайн после разбора колонок.
      const дляЦвета=[n.имя,n.результат,n.основание,n.примечание].filter(Boolean).join(' ');
      items.push({date:parseDate(n.date),
                  имя:(префикс?префикс+': ':'')+n.имя,
                  время:n.время,место:n.место,результат:n.результат,
                  основание:n.основание,примечание:n.примечание,
                  размещено:n.размещено,
                  kind:classifyKind(дляЦвета)});
    });
  };
  // Веха — синтетическая строка без колонок (поступление, исход кассации).
  const веха=(d,текст,kind)=>{
    if(!d)return;
    items.push({date:d,имя:текст,время:'',место:'',результат:'',
                основание:'',примечание:'',размещено:'',kind:kind||'info'});
  };
  const нужна=(s)=>!стадия||стадия===s;

  if(нужна('fi')){
    // Предпочитаем полный список событий, иначе fallback на last_event
    if(fi.events&&fi.events.length)pushEvents(fi.events);
    else if(fi.event_date&&fi.last_event){
      pushEvents([{date:fi.event_date,text:fi.last_event}]);
    }
    веха(parseDate(fi.filing_date),'Поступление в 1-ю инстанцию');
    // «Движение жалобы» с вкладки «Обжалование решений» — это события
    // карточки 1-й инстанции, поэтому остаются здесь (решение юриста).
    pushEvents(fi.appeal_events,'Апел. жалоба');
    pushEvents(fi.cassation_events,'Касс. жалоба');
    // Исполнительные листы живут в отдельной вкладке карточки суда, а не в
    // «Движениях дела», поэтому в ленту сами не попадали: после «решения»
    // хронология обрывалась, хотя выдача листа — событие дела (в дайджесте
    // оно событием и является: fi_writ_issued / fi_writ_status_changed).
    // Секция выше остаётся реестром реквизитов, лента — историей.
    // Листы одной даты с одинаковым типом и статусом схлопываем в один пункт
    // со счётчиком: дедуп ленты по (дата, имя) убил бы их молча, а «выдан
    // лист» вместо «выдано 2 листа» — потеря факта (2-3725/2026: два листа
    // 16.07 в один ОСП).
    const листыПоДате=new Map();
    (fi.writs||[]).forEach(w=>{
      const d=parseDate(w.issue_date||'');
      if(!d)return;
      const st=(w.status||'').trim();
      const обеспечение=classifyWritKind(w,c)==='interim';
      const ключ=[d,обеспечение?'i':'e',st].join('|');
      const г=листыПоДате.get(ключ);
      if(г)г.n++;
      else листыПоДате.set(ключ,{d:d,обеспечение:обеспечение,st:st,n:1});
    });
    листыПоДате.forEach(г=>{
      const имя=г.обеспечение?'Выдан обеспечительный лист (арест)':'Выдан исполнительный лист';
      const отозван=!!г.st&&г.st!=='Выдан';
      // Дату смены статуса суд не публикует (в таблице только дата выдачи) —
      // текущий статус приписываем к той же вехе, а не выдумываем вторую.
      веха(г.d,
           имя+(г.n>1?` (${г.n} шт.)`:'')+(отозван?' — '+г.st:''),
           отозван?'danger':'success');
    });
  }
  if(нужна('ap')){
    if(ap.events&&ap.events.length)pushEvents(ap.events);
    else if(ap.event_date&&ap.last_event){
      pushEvents([{date:ap.event_date,text:ap.last_event}]);
    }
    веха(parseDate(ap.filing_date),'Поступление в апелляцию');
  }
  if(нужна('cs')){
    if(cs.events&&cs.events.length)pushEvents(cs.events);
    веха(parseDate(cs.filing_date),'Поступление в кассацию');
    if(cs.decision_date&&cs.outcome){
      const outcomeLabel=CASS_RESULT_LABELS[cs.outcome]||'';
      if(outcomeLabel)веха(parseDate(cs.decision_date),'Кассация: '+outcomeLabel,classifyKind(outcomeLabel));
    }
  }
  // Legacy / top-level event. Только в общем списке: c.lastEvent и
  // c.dateReceived взяты из c.* и относятся к ТЕКУЩЕЙ стадии дела — в
  // стадийных ветках они приписали бы, например, дату подачи в кассацию
  // вкладке 1-й инстанции. Там своя веха «Поступление в …» из filing_date.
  if(!стадия){
    if(!items.length&&c.lastEvent)pushEvents([{date:c.lastEventDate,text:c.lastEvent}]);
    if(c.dateReceived&&!items.find(x=>x.date===c.dateReceived))веха(c.dateReceived,'Дата поступления');
  }
  // Дедупликация по (дата, имя, результат) и сортировка по убыванию даты
  const seen=new Set();
  return items.filter(x=>{
    if(!x.date)return false;
    const k=x.date+'|'+x.имя+'|'+x.результат;
    if(seen.has(k))return false;
    seen.add(k);
    return true;
  }).sort((a,b)=>(b.date||'').localeCompare(a.date||''));
}

/* ===== Чистый вьюер строки хронологии =====
 * item из buildTimeline + заранее вычисленный dayDiff → слоты для рендера.
 * Никаких Date/DOM/toLocaleDateString: функция исполняется в node
 * поведенческим тестом (test_frontend_timeline.py), как peelLegacyText.
 * Правила (утверждены юристом):
 *   заседание (classifyEvent(имя)!=null): время — В СТРОКЕ ДАТЫ
 *     («27.07.2026 · 14:00»); у будущих — срочность today (0–1) / soon (2–7) /
 *     future (>7) и бейдж «сегодня/завтра/через N дней» (с 7 дней бейдж пуст,
 *     остаётся только цвет — как день недели у «Ключевых дат»);
 *   служебное событие: время — тихий штамп в строке даты («31.03.2026, 13:22»);
 *   место — всегда отдельная заметная строка (.tl-place);
 *   «размещено DD.MM.YYYY» — всегда отдельная самая тихая строка (.tl-meta). */
function tlItemView(it,дней){
  const ddmm=(s)=>{ // детерминированное DD.MM.YYYY без Date (node-safe)
    if(!s)return '—';
    const iso=s.match(/^(\d{4})-(\d{2})-(\d{2})/);
    if(iso)return iso[3]+'.'+iso[2]+'.'+iso[1];
    const ru=s.match(/^(\d{1,2})\.(\d{1,2})\.(\d{4})$/);
    if(ru)return ru[1].padStart(2,'0')+'.'+ru[2].padStart(2,'0')+'.'+ru[3];
    return s;
  };
  const заседание=classifyEvent(it.имя)!==null;
  const дата=ddmm(it.date);
  const время=заседание?(it.время||''):'';
  const штамп=заседание?'':(it.время||'');
  const будущее=заседание&&дней!==null&&дней!==undefined&&дней>=0;
  const срочность=будущее?(дней<=1?'today':дней<=7?'soon':'future'):'';
  return {
    дата:дата,
    время:время,
    штамп:штамп,
    датаСтрока:дата+(время?' · '+время:'')+(штамп?', '+штамп:''),
    бейдж:будущее?relTextFromDays(дней):'',
    срочность:срочность,
    шапка:[it.имя,it.результат].filter(Boolean).join(' — '),
    подробности:[it.основание,it.примечание].filter(Boolean).join(' · '),
    место:it.место||'',
    размещено:it.размещено?'размещено '+ddmm(it.размещено):'',
  };
}

/* AI анализ опубликованного акта (LLM-фрагмент дайджеста, привязанный
 * к делу в Python через attach_act_analyses). Если у активной стадии
 * (drawerStage) есть act_analysis — рисуем секцию с акцентным фоном.
 * При наличии разбора у обеих стадий показываем разбор для активной
 * вкладки; переключение вкладок перерендерит drawer и подменит секцию.
 * Если нет разбора — секция вообще не выводится (нет шумных пустот). */
function buildActAnalysisSectionHtml(c){
  const stage=drawerStage==='fi'?'fi':drawerStage==='ap'?'ap':drawerStage==='cs'?'cs':null;
  const data=stage==='fi'?(c._fi&&c._fi.act_analysis):stage==='ap'?(c._ap&&c._ap.act_analysis):stage==='cs'?(c._cs&&c._cs.act_analysis):null;
  if(!data||!data.html)return'';
  const meta=[];
  if(data.act_date)meta.push('по акту от '+formatDate(parseDate(data.act_date)));
  const isRaw=data.source==='raw_act';
  if(isRaw)meta.push('сырая мотивировка из карточки суда');
  const metaHtml=meta.length?`<div class="ai-meta">${meta.join(' · ')}</div>`:'';
  return `<div class="drawer-section" id="ai-act-analysis">
    <div class="drawer-section-title">AI анализ опубликованного акта</div>
    <div class="ai-analysis-block${isRaw?' is-raw':''}">
      <div class="ai-analysis-html">${stripActAnalysisHeader(data.html,c.caseNumber)}</div>
      ${metaHtml}
    </div>
  </div>`;
}

/* Срезает «заголовочный» первый <p> разбора, если он содержит ссылку на
 * текущее дело — эта строка дублирует hero drawer (номер + стороны).
 * Сравнение по bareCaseNumber: дайджест может ссылаться на номер с/без
 * суффикса переномерования. Если первый <p> не похож на шапку — оставляем.
 */
function stripActAnalysisHeader(html,caseNumber){
  if(!html||!caseNumber)return html||'';
  const target=bareCaseNumber(caseNumber);
  if(!target)return html;
  const m=String(html).match(/^\s*<p\b[^>]*>([\s\S]*?)<\/p>\s*/i);
  if(!m)return html;
  const head=m[1];
  const linkM=head.match(/<a[^>]*><b>([^<]+)<\/b><\/a>/);
  if(!linkM)return html;
  if(bareCaseNumber(linkM[1])!==target)return html;
  return html.slice(m[0].length);
}

/* Якорный скролл к секции «AI анализ» из чипа в «Ключевых датах». */
function scrollToActAnalysis(){
  const el=document.getElementById('ai-act-analysis');
  if(el)el.scrollIntoView({behavior:'smooth',block:'start'});
}

/* Номер листа переносится ТОЛЬКО по «#» (было word-break:break-all — рвало
 * посреди токена в произвольном месте). На 15px mono «86RS0004#2-7806/2026#1»
 * ≈ 200px и в drawer влезает целиком; <wbr> нужен только на 320px. */
function writNumHtml(v){
  return escHtml(String(v||'')).replace(/#/g,'#<wbr>');
}

// Секция «Исполнительные листы» в drawer (трек исков банка): реквизиты
// каждого листа показываются явно — title-тултип бейджа «🧾 ИЛ» на
// телефоне не работает вообще, а на десктопе требует задержки наведения.
// Герой карточки — НОМЕР листа: им юрист оперирует (передача приставам,
// отзыв, отслеживание ИП), поэтому он крупный, моноширинный, выделяется
// целиком долгим тапом (user-select:all) и копируется одной кнопкой.
function buildWritsSectionHtml(c){
  if(!c.writs||!c.writs.length)return '';
  const total=c.writs.length;
  // Заголовок называет то, что внутри. «Исполнительные листы (4)» при четырёх
  // обеспечительных (реальный кейс 2-3575/2026) юрист читает как «лист на
  // исполнение есть» — а его нет, дело стоит в очереди «Ждут ИЛ».
  const наИсполнение=c.writs.filter(w=>classifyWritKind(w,c)!=='interim').length;
  const обеспечительных=total-наИсполнение;
  // Тип листа в строке — только когда секция смешанная: в однородной он
  // дословно повторял бы заголовок (решение юриста 28.07.2026).
  const смешанная=наИсполнение>0&&обеспечительных>0;
  const rows=c.writs.map((w,i)=>{
    const st=(w.status||'').trim();
    const активен=st==='Выдан';
    const cls=активен?'writ-issued':'writ-inactive';
    const kind=classifyWritKind(w,c);
    // Для 'unknown' (нет даты выдачи) подпись не выводим: «тип не определён»
    // юристу ничего не даёт.
    const kindLabel=!смешанная?'':kind==='interim'?'🛡 Обеспечительные меры':kind==='enforcement'?'🧾 На исполнение решения':'';
    // Электронный ИД и бумажный бланк — РАЗНЫЕ реквизиты одного листа, а не
    // взаимозаменяемые (в пробе есть и «86RS0004#2-4440/2025#1», и
    // «ФС № 039166358»). Было `electronic_id||blank_number` — бумажный номер
    // молча пропадал бы, заполни суд обе колонки. Текстовых подписей у
    // реквизитов нет (убраны 28.07.2026): форматы самоописательны —
    // бумажный бланк начинается с «ФС», электронный ИД собран через «#».
    const ids=[w.electronic_id,w.blank_number]
      .map(v=>String(v||'').trim())
      .filter(Boolean);
    const idsHtml=ids.map(v=>`<div class="writ-id-row"><span class="writ-num">${writNumHtml(v)}</span>${copyBtnHtml(v,'Скопировать номер листа','writ-copy')}</div>`).join('');
    // «Лист N из M» — при нескольких листах номер и статус читаются в паре:
    // в одном деле бывает «…#1 Возвращен» + «…#2 Выдан» с одной датой и одним
    // ОСП (Советский, 2-37/2026), и суффикс — единственный различитель.
    return `<div class="writ-row${активен?'':' is-inactive'}">
      <div class="writ-row-top">
        ${total>1?`<span class="writ-count">Лист ${i+1} из ${total}</span>`:''}
        <b class="writ-date">${escHtml(w.issue_date||'дата не указана')}</b>
        <span class="badge badge-compact badge-writ-status ${cls}">${escHtml(st||'—')}</span>
      </div>
      ${idsHtml}
      ${kindLabel?`<div class="writ-kind">${kindLabel}</div>`:''}
      ${w.recipient?`<div class="writ-recipient" title="${escHtml(w.recipient)}">→ ${escHtml(shortBailiff(w.recipient))}</div>`:''}
    </div>`;
  }).join('');
  // Эмодзи в заголовке — те же, что у бейджей «🧾 ИЛ»/«🛡 Обеспечение»:
  // обеспечительная секция считывается щитом с первого взгляда (решение
  // юриста 28.07.2026).
  const заголовок=наИсполнение
    ?`🧾 Исполнительные листы (${наИсполнение})`
      +(обеспечительных?` <span class="ws-extra">· обеспечительных ${обеспечительных}</span>`:'')
    :`🛡 Обеспечительные листы (${total})`;
  return `<div class="drawer-section">
    <div class="drawer-section-title">${заголовок}</div>
    <div class="writ-list">${rows}</div>
  </div>`;
}

// Дата последнего УСПЕШНОГО чтения карточки выбранной инстанции. Не подменяем
// её общим updated_at файла: парсер мог обновить набор данных, но не открыть
// конкретный сайт суда. Ручная сборка DD.MM.YYYY исключает сдвиг даты из-за TZ.
function courtCheckDate(raw){
  const iso=parseDate(String(raw||'').trim());
  const m=iso.match(/^(\d{4})-(\d{2})-(\d{2})$/);
  if(!m)return '';
  const y=Number(m[1]),month=Number(m[2]),day=Number(m[3]);
  const dt=new Date(Date.UTC(y,month-1,day));
  if(dt.getUTCFullYear()!==y||dt.getUTCMonth()!==month-1||dt.getUTCDate()!==day)return '';
  return`${m[3]}.${m[2]}.${m[1]}`;
}

function drawerFreshnessHtml(stageData){
  const checked=courtCheckDate(stageData&&stageData.last_checked_at);
  const icon=checked
    ?'<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><circle cx="12" cy="12" r="9"/><path d="m8 12 2.5 2.5L16 9"/></svg>'
    :'<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><circle cx="12" cy="12" r="9"/><path d="M12 7v5l3 2"/></svg>';
  const longLabel=checked?'Проверено на сайте суда':'Проверка сайта суда';
  const shortLabel=checked?'Проверено на сайте':'Проверка сайта';
  return`<div class="drawer-freshness${checked?'':' is-missing'}" aria-live="polite">
    <span class="drawer-freshness-icon">${icon}</span>
    <span class="drawer-freshness-label"><span class="drawer-freshness-long">${longLabel}</span><span class="drawer-freshness-short">${shortLabel}</span></span>
    <span class="drawer-freshness-date">${checked||'не зафиксирована'}</span>
  </div>`;
}

function renderDrawer(c){
  const vm=prepareCaseViewModel(c);
  const isNew=isNewCase(c);
  const hasFi=!!(c._fi&&c._fi.case_number);
  const hasAp=!!(c._ap&&c._ap.case_number);
  const hasCs=!!(c._cs&&c._cs.case_number);
  // ≥2 открытых стадий — рендерим вкладки. Для дел в кассации это
  // FI + Кассация (если апел. ветка отсутствовала из-за discovery)
  // или все три, если апелляция тоже разобрана.
  const stagesOpen=(hasFi?1:0)+(hasAp?1:0)+(hasCs?1:0);
  const hasMultiStage=stagesOpen>=2;
  const idx=findCaseIdx(c.caseNumber);
  const totalFiltered=filteredCases.length;
  const stageBadge=stageBadgeHtml(c);

  // Выбор stage-data для отображения трёх-стадийных блоков
  const stageData=drawerStage==='fi'?c._fi:drawerStage==='ap'?c._ap:drawerStage==='cs'?c._cs:null;
  const courtLink=drawerStage?stageCourtLink(drawerStage,stageData):c.link;

  // Стадийно-зависимые «Ключевые даты»: на каждой вкладке drawer'а
  // (1 инст. / апел. / кассация) свои даты — берём из соответствующего
  // блока _fi/_ap/_cs. Когда drawerStage совпадает с текущей стадией дела
  // (c.stage), значения уже посчитаны в processJson на уровне c.* — этим
  // и пользуемся как первичным fallback'ом; для остальных вкладок —
  // достаём из соответствующего блока.
  let kdReceived=c.dateReceived;
  let kdNext=c.nextDate;
  let kdNextLabel=c.nextDateLabel;
  let kdHearingTime=c.hearingTime;
  let kdActDate=c.actDate;
  // event_date — дата последней строки движения ЛЮБОГО рода; со 03.09.2026
  // это лишь последний фолбэк даты решения (stageResolvedDate), не сама дата.
  let kdLastEventDate=c.lastEventDate;
  let kdResultPresent=vm.resultPresent;
  if(drawerStage==='fi'&&c._fi){
    if(c.stage==='first_instance'){
      // Совпадает с активной стадией — kd* уже корректные (взяты из c.*).
      // На случай discovery-стаба без filing_date — fallback на c.dateReceived.
      kdReceived=parseDate(c._fi.filing_date)||kdReceived;
    }else{
      // Чужая вкладка — НЕ фолбачить на c.* (там даты другой стадии).
      kdReceived=parseDate(c._fi.filing_date||'')||'';
      kdNext=parseDate(c._fi.hearing_date||'')||'';
      kdNextLabel=kdNext?'Заседание':'';
      kdHearingTime=c._fi.hearing_time||'';
      kdActDate=parseDate(c._fi.act_date||'')||'';
      kdLastEventDate=parseDate(c._fi.event_date||'')||'';
      kdResultPresent=!!(c._fi.result);
    }
  }else if(drawerStage==='ap'&&c._ap){
    if(c.stage==='appeal'){
      kdReceived=parseDate(c._ap.filing_date)||kdReceived;
    }else{
      kdReceived=parseDate(c._ap.filing_date||'')||'';
      kdNext=parseDate(c._ap.hearing_date||'')||'';
      kdNextLabel=kdNext?'Заседание':'';
      kdHearingTime=c._ap.hearing_time||'';
      kdActDate=parseDate(c._ap.act_date||'')||'';
      kdLastEventDate=parseDate(c._ap.event_date||'')||'';
      kdResultPresent=!!(c._ap.result);
    }
  }else if(drawerStage==='cs'&&c._cs){
    kdReceived=parseDate(c._cs.filing_date||'')||(isCassationStage(c)?kdReceived:'');
    // Приоритет: «без движения» → ближайшее заседание. Но если назначение
    // позже suspended_until — «без движения» уже отменено фактически.
    const _su=c._cs.suspended_until?parseDate(c._cs.suspended_until):'';
    const _hd=c._cs.hearing_date?parseDate(c._cs.hearing_date):'';
    if(_su&&(!_hd||_su>_hd)){
      kdNext=_su;
      kdNextLabel='Без движения до';
    }else if(_hd){
      kdNext=_hd;
      kdNextLabel='Заседание';
    }else{
      kdNext='';kdNextLabel='';
    }
    kdHearingTime=c._cs.hearing_time||'';
    kdActDate=parseDate(c._cs.act_date||'')||'';
    kdLastEventDate=parseDate(c._cs.decision_date||'')||'';
    kdResultPresent=!!(c._cs.outcome);
  }

  // Hero — статус и публикация акта дублируются в подзаголовке и «Ключевых
  // датах», поэтому отдельный блок hero-badges не выводим.
  // Бейдж роли — только у третьего лица (решение юриста 28.07.2026): роли
  // «истец»/«ответчик» и так видны из подсветки ПАО Сбербанк в строках
  // сторон ниже, а третьего лица в этих строках нет.
  const roleBadge=c.sberbankRole==='plaintiff'||c.sberbankRole==='defendant'?'':'<span class="badge badge-third">Сбер — 3-е лицо</span>';

  const plHtml=highlightSberbank(shortParty(c.plaintiff));
  const dfHtml=highlightSberbank(shortParty(c.defendant));

  // Key dates — используем kd* (зависят от drawerStage). Блок стадии для
  // даты решения: вкладка drawer'а, а без вкладок (drawerStage=null) —
  // блок активной стадии дела.
  const kdStageKey=(drawerStage==='fi'||drawerStage==='ap'||drawerStage==='cs')?drawerStage:(c.stage==='appeal'?'ap':isCassationStage(c)?'cs':'fi');
  const kdBlock=kdStageKey==='ap'?c._ap:kdStageKey==='cs'?c._cs:c._fi;
  const resolvedDate=kdResultPresent?(stageResolvedDate(kdStageKey,kdBlock)||kdLastEventDate||kdNext):'';
  // Решённое без распознанного вердикта (передача по подсудности: статус
  // «Решено», normalizeResult молчит) — заседание всё равно последнее, а не
  // «следующее не назначено». Только на вкладке активной стадии: c.status
  // говорит о ней.
  const kdActiveKey=c.stage==='appeal'?'ap':isCassationStage(c)?'cs':'fi';
  const kdDecided=kdResultPresent||(kdStageKey===kdActiveKey&&c.status==='decided');
  const hear=hearingRowState({kdNext:kdNext,kdNextLabel:kdNextLabel,kdResultPresent:kdDecided,resolvedDate:resolvedDate,timezone:hearingTimezone(c,kdStageKey)});
  const hearD=kdNext?dayDiff(kdNext,hearingTimezone(c,kdStageKey)):null;
  const hearCls=hearD===0||hearD===1?'kv-today':(hearD!==null&&hearD<=7&&hearD>0?'kv-soon':'');
  const rel=kdNext?relativeDateText(kdNext,hearingTimezone(c,kdStageKey)):'';
  const kdZone=hearingZoneLabel(c,kdStageKey);
  // «(вчера, следующее не назначено)» / «(прошло, следующее не назначено)».
  const hearNote=hear.note?`${rel||'прошло'}, ${hear.note}`:rel;
  const hearValue=kdNext
    ?`${hear.prefix}${formatDate(kdNext)}${kdHearingTime?' · '+escHtml(kdHearingTime)+(kdZone?' · '+escHtml(kdZone):''):''}${hearNote?` <span style="color:var(--slate-500);font-weight:500;">(${hearNote})</span>`:''}`
    :'—';

  let keyDates=`<div class="kv-grid">`;
  if(kdReceived)keyDates+=`<div class="kv-k">Поступление</div><div class="kv-v kv-mono">${formatDate(kdReceived)}</div>`;
  if(hear.show)keyDates+=`<div class="kv-k">${hear.label}</div><div class="kv-v kv-mono ${hearCls}">${hearValue}</div>`;
  if(kdResultPresent&&resolvedDate){
    keyDates+=`<div class="kv-k">${resolvedRowLabel(kdStageKey,kdBlock)}</div><div class="kv-v kv-mono">${formatDate(resolvedDate)}</div>`;
  }
  if(kdActDate){
    // Если для активной стадии есть LLM-разбор акта — рядом с датой
    // показываем кликабельный чип-якорь, скроллящий к секции «AI анализ».
    const stageAnalysis=drawerStage==='fi'?(c._fi&&c._fi.act_analysis):drawerStage==='ap'?(c._ap&&c._ap.act_analysis):drawerStage==='cs'?(c._cs&&c._cs.act_analysis):null;
    const chip=stageAnalysis?` <span class="badge-ai-analysis" onclick="scrollToActAnalysis()" title="Перейти к AI-анализу акта">✨ AI-анализ</span>`:'';
    keyDates+=`<div class="kv-k">${kdStageKey==='cs'?'Дата опубликованного акта':'Публикация акта'}</div><div class="kv-v kv-mono">${formatDate(kdActDate)}${chip}</div>`;
  }
  // Ключевая дата «Жалоба предъявлена» — крайний свежий факт подачи апел.
  // или касс. жалобы (либо «Подана» без даты, если парсер ещё не подтянул
  // дату из вкладки «Обжалование решений»). Видна сразу под «Решением».
  // Учитываем и sent_to_* — суд не всегда публикует регистрацию жалобы, но
  // отметку «направлено в вышестоящую инстанцию» ставит. Бейдж «Обжалуется»
  // (pendingAppealBadge) на них реагировал всегда, а строка — нет: дело с
  // одним лишь «направлено» показывало бейдж и пустое место под ним.
  const fiKv=c._fi||{};
  const kvCass=fiKv.cassation_filed||fiKv.sent_to_cassation;
  if(fiKv.appeal_filed||fiKv.sent_to_appeal||kvCass){
    const kind=kvCass?'кассац.':'апел.';
    const filedD=kvCass?fiKv.cassation_filed_date:fiKv.appeal_filed_date;
    const sentD=kvCass?fiKv.sent_to_cassation_date:fiKv.sent_to_appeal_date;
    // Дату отправки за дату подачи не выдаём — она помечена отдельно.
    const d=filedD||sentD;
    const note=filedD?kind:`${kind}, направлено`;
    // ⚠️ formatDate ждёт ISO: в first_instance даты лежат в ДД.ММ.ГГГГ, и без
    // parseDate new Date('03.06.2026') читался как 6 марта — 28 дел корпуса
    // показывали дату подачи жалобы с переставленными днём и месяцем.
    const val=d?`${formatDate(parseDate(d))} <span style="color:var(--slate-500);font-weight:500;">(${note})</span>`
                :`<span style="color:var(--slate-500);font-weight:500;">${kind} жалоба подана</span>`;
    keyDates+=`<div class="kv-k">Жалоба предъявлена</div><div class="kv-v kv-mono">${val}</div>`;
  }
  // Срок для возражений — сразу под подачей жалобы: это её прямое следствие
  // и единственный дедлайн работы юриста на этой стадии.
  keyDates+=objectionsKvHtml(c);
  // Для иска банка исполнительный лист и есть цель дела — дата свежайшего
  // листа на исполнение решения должна читаться там же, где остальные ключевые
  // даты, а не только в секции ниже. Только на вкладке 1-й инст.: листы — её
  // артефакт (fi.writs).
  if(drawerStage==='fi'||!hasMultiStage){
    keyDates+=mergedIntoKvHtml(c);
    const наИсполнение=(c.writs||[]).filter(w=>classifyWritKind(w,c)==='enforcement');
    const датыИЛ=наИсполнение.map(w=>parseDate(w.issue_date||'')).filter(Boolean).sort();
    if(датыИЛ.length){
      const хвост=датыИЛ.length>1?` <span style="color:var(--slate-500);font-weight:500;">(листов: ${датыИЛ.length})</span>`:'';
      keyDates+=`<div class="kv-k">🧾 ИЛ выдан</div><div class="kv-v kv-mono">${formatDate(датыИЛ[датыИЛ.length-1])}${хвост}</div>`;
    }else{
      // Листа нет — показываем, с какого числа решение в силе и сколько дело
      // уже ждёт. Дата расчётная (по ГПК: мотивировка/вручение + месяц,
      // заочные — ст. 237/формула ВС), поэтому подписана.
      // Второй рубеж «решение есть» (03.09.2026): первый — гейт в
      // bank_legal_force_est, но снимок данных до ближайшего прогона ещё
      // держит штамп у живых дел (342 из 554 на момент починки). Только
      // трек «Иски банка»: у дела, уехавшего в основную картотеку с
      // жалобой, штамп стар, а решение с жалобой в силу не вступило.
      const ожидание=awaitingWritDays(c);
      const сила=parseDate((c._fi&&c._fi.legal_force_est)||'');
      if(сила&&kdResultPresent&&c._bankTrack){
        const lvl=awaitingWritLevel(ожидание);
        const помечено=writWaivedInfo(c);
        // ⚠️ Ветка пометки идёт ПЕРВОЙ: у помеченного дела awaitingWritDays
        // возвращает null, уровень пустой — и хвост напечатал бы «(ещё не в
        // силе)» на деле, вступившем в силу 171 день назад.
        const хвост=помечено
          ? ` <span class="kv-waived">лист не нужен — ${escHtml(WRIT_WAIVE_LABELS[помечено.reason]||'иное')}${помечено.at?', '+escHtml(formatDate(parseDate(помечено.at))):''}</span>`
          : (lvl?` <span class="kv-await aw-${lvl}">ждёт ИЛ ${ожидание} дн.</span>`
                : ` <span style="color:var(--slate-500);font-weight:500;">(ещё не в силе)</span>`);
        keyDates+=`<div class="kv-k">Вступило в силу</div><div class="kv-v kv-mono">${formatDate(сила)} <span style="color:var(--slate-500);font-weight:500;">(расч.)</span>${хвост}</div>`;
      }
    }
    keyDates+=defaultCopyKvHtml(c);
    keyDates+=defaultCancellationKvHtml(c);
  }
  keyDates+=`</div>`;

  // Суд/состав
  let courtSection='';
  if(drawerStage==='fi'&&stageData){
    const fi=stageData;
    let grid=`<div class="kv-grid">`;
    if(fi.case_number)grid+=`<div class="kv-k">Номер дела</div><div class="kv-v kv-mono">${escHtml(fi.case_number)}</div>`;
    if(fi.court)grid+=`<div class="kv-k">Суд</div><div class="kv-v">${escHtml(fi.court)}</div>`;
    if(fi.judge)grid+=`<div class="kv-k">Судья</div><div class="kv-v">${escHtml(fi.judge)}</div>`;
    // Если фронт уже распознал вердикт по last_event (c.result!=='pending'),
    // а парсер ещё не успел переключить fi.status — показываем «Решено»
    // и точный результат, а не устаревшее «В производстве»/пустую строку.
    const fiResolved=c.stage==='first_instance'&&c.result&&c.result!=='pending';
    const fiStatusDisplay=fiResolved?'Решено':fi.status;
    const fiResultDisplay=fiResolved?(FI_RESULT_LABELS[c.result]||fi.result):fi.result;
    if(fiStatusDisplay)grid+=`<div class="kv-k">Статус</div><div class="kv-v">${escHtml(fiStatusDisplay)}</div>`;
    if(fiResultDisplay)grid+=`<div class="kv-k">Результат</div><div class="kv-v">${escHtml(fiResultDisplay)}</div>`;
    grid+=`</div>`;
    // Полный текст решения — свёрткой, как у кассации. Парсер режет акт по
    // ACT_TEXT_LIMIT, и у большинства дел текст упирается ровно в потолок,
    // поэтому обрезку помечаем явно: иначе юрист решит, что так написал суд.
    if(fi.act_text){
      const обрезан=fi.act_text.length>=8000;
      grid+=`<details class="act-block"><summary>Текст решения (полный)</summary><pre class="act-pre">${escHtml(fi.act_text)}</pre>${обрезан?'<div class="act-note">Текст обрезан при загрузке — полная версия в карточке дела.</div>':''}</details>`;
    }
    courtSection=grid;
  }else if(drawerStage==='ap'&&stageData){
    const ap=stageData;
    let grid=`<div class="kv-grid">`;
    if(ap.case_number)grid+=`<div class="kv-k">Номер дела</div><div class="kv-v kv-mono">${escHtml(ap.case_number)}</div>`;
    // Строка «Суд» — как на вкладках 1-й инст. и кассации (полное имя из
    // данных, без сокращения). Апелляция была единственной вкладкой без неё.
    if(ap.court)grid+=`<div class="kv-k">Суд</div><div class="kv-v">${escHtml(ap.court)}</div>`;
    if(ap.judge_reporter)grid+=`<div class="kv-k">Судья-докл.</div><div class="kv-v">${escHtml(ap.judge_reporter)}</div>`;
    if(ap.status){
      // В апелляции «Решено» корректнее называть «Рассмотрено»
      const apStatusDisplay=ap.status.trim().toLowerCase()==='решено'?'Рассмотрено':ap.status;
      grid+=`<div class="kv-k">Статус</div><div class="kv-v">${escHtml(apStatusDisplay)}</div>`;
    }
    if(ap.result)grid+=`<div class="kv-k">Результат</div><div class="kv-v">${escHtml(ap.result)}</div>`;
    // Краткая инфа о первой инстанции, если у FI есть только суд/судья, но нет полной вкладки
    if(!hasFi&&c._fi&&(c._fi.court||c._fi.judge)){
      const parts=[];
      if(c._fi.court)parts.push(escHtml(c._fi.court));
      if(c._fi.judge)parts.push('судья '+escHtml(c._fi.judge));
      grid+=`<div class="kv-k">Из</div><div class="kv-v kv-v-muted">${parts.join(' · ')}</div>`;
    }
    grid+=`</div>`;
    // Полный текст апел. определения — свёрткой, как у 1-й инст. и кассации.
    // Поле пишется с 13.08.2026 (только новые акты) — у старых дел его нет.
    if(ap.act_text){
      const обрезан=ap.act_text.length>=8000;
      grid+=`<details class="act-block"><summary>Текст определения (полный)</summary><pre class="act-pre">${escHtml(ap.act_text)}</pre>${обрезан?'<div class="act-note">Текст обрезан при загрузке — полная версия в карточке дела.</div>':''}</details>`;
    }
    courtSection=grid;
  }else if(drawerStage==='cs'&&stageData){
    const cs=stageData;
    let grid=`<div class="kv-grid">`;
    if(cs.case_number)grid+=`<div class="kv-k">Номер дела</div><div class="kv-v kv-mono">${escHtml(cs.case_number)}</div>`;
    if(cs.cassation_number)grid+=`<div class="kv-k">Касс. №</div><div class="kv-v kv-mono">${escHtml(cs.cassation_number)}</div>`;
    if(cs.court)grid+=`<div class="kv-k">Суд</div><div class="kv-v">${escHtml(cs.court)}</div>`;
    if(cs.judge)grid+=`<div class="kv-k">Судья-докл.</div><div class="kv-v">${escHtml(cs.judge)}</div>`;
    // Даты (filing_date / suspended_until / decision_date) теперь живут
    // в блоке «Ключевые даты» — здесь дублировать не надо.
    // Заявитель: ФИО + статус (Истец/Ответчик/3-е лицо в исходном деле) +
    // бейдж «Банк-заявитель» если кассац. жалобу подаёт Сбер.
    if(cs.appellant){
      const bankBadge=cs.appellant_is_bank?' <span class="badge badge-bank badge-compact">Банк-заявитель</span>':'';
      const status=cs.appellant_status?` <span class="kv-v-muted">· ${escHtml(cs.appellant_status.toLowerCase())}</span>`:'';
      grid+=`<div class="kv-k">Заявитель</div><div class="kv-v">${escHtml(cs.appellant)}${status}${bankBadge}</div>`;
    }
    // Статус кассации:
    // • outcome непуст → CASS_RESULT_LABELS[outcome] (исход вынесен).
    // • outcome пуст, есть актуальный suspended_until (новое назначение НЕ
    //   позже него) → «Оставлено без движения до …».
    // • иначе → «В производстве» (CASS_RESULT_LABELS[''] fallback).
    let statusLabel=CASS_RESULT_LABELS[cs.outcome||''];
    if(!cs.outcome&&cs.suspended_until){
      const _suSt=parseDate(cs.suspended_until);
      const _hdSt=cs.hearing_date?parseDate(cs.hearing_date):'';
      if(!_hdSt||_suSt>_hdSt){
        statusLabel='Оставлено без движения до '+formatDate(_suSt);
      }
    }
    if(statusLabel)grid+=`<div class="kv-k">Статус</div><div class="kv-v">${escHtml(statusLabel)}</div>`;
    if(cs.result_for_appeal)grid+=`<div class="kv-k">Для апел.</div><div class="kv-v">${escHtml(cs.result_for_appeal)}</div>`;
    // Краткая инфа о первой инстанции, если её вкладки нет (discovery — apel
    // ветки нет, fi есть только как стаб с court+judge).
    if(!hasFi&&c._fi&&(c._fi.court||c._fi.judge)){
      const parts=[];
      if(c._fi.court)parts.push(escHtml(c._fi.court));
      if(c._fi.judge)parts.push('судья '+escHtml(c._fi.judge));
      grid+=`<div class="kv-k">Из</div><div class="kv-v kv-v-muted">${parts.join(' · ')}</div>`;
    }
    grid+=`</div>`;
    // Полный текст определения: показывается раскрываемым блоком, чтобы
    // не «топить» drawer длинной портянкой (act_text может быть до 30 КБ).
    if(cs.act_text){
      grid+=`<details class="cass-act"><summary>Текст определения (полный)</summary><pre class="cass-act-pre">${escHtml(cs.act_text)}</pre></details>`;
    }
    courtSection=grid;
  }else{
    // Legacy (CSV case без _fi/_ap)
    let grid=`<div class="kv-grid">`;
    if(c.firstInstanceCourt)grid+=`<div class="kv-k">Суд 1 инст.</div><div class="kv-v">${escHtml(c.firstInstanceCourt)}</div>`;
    if(c.firstInstanceJudge)grid+=`<div class="kv-k">Судья 1 инст.</div><div class="kv-v">${escHtml(c.firstInstanceJudge)}</div>`;
    if(c.appellateJudge)grid+=`<div class="kv-k">Судья-докл.</div><div class="kv-v">${escHtml(c.appellateJudge)}</div>`;
    if(c.resultRaw&&c.result!=='pending')grid+=`<div class="kv-k">Решение</div><div class="kv-v">${escHtml(c.resultRaw)}</div>`;
    grid+=`</div>`;
    courtSection=grid;
  }

  // Timeline. Стадийность гейтим тем же условием, что и вкладки: без вкладок
  // юристу нечем вернуться к остальным инстанциям, а данные хронологии
  // (filing_date/last_event/events) живут в блоке независимо от case_number,
  // на котором завязаны hasFi/hasAp/hasCs — иначе получили бы «Нет событий».
  const tl=buildTimeline(c,(hasMultiStage&&stageData)?drawerStage:null);
  const стадияПодпись=hasMultiStage?(drawerStage==='fi'?' — 1-я инстанция':drawerStage==='ap'?' — апелляция':drawerStage==='cs'?' — кассация':''):'';
  let timelineHtml='';
  if(tl.length){
    // Водораздел «уже было»: индекс первого прошедшего события. Рисуем
    // разделитель, только если выше него есть будущие события (индекс > 0).
    // Считаем по дате, а не по «заседание/нет»: будущее любое событие —
    // выше водораздела. null-даты findIndex пропускает.
    const дниTl=tl.map(it=>dayDiff(it.date));
    const водораздел=дниTl.findIndex(d=>d!==null&&d<0);
    timelineHtml='<div class="timeline">'+tl.map((it,i)=>{
      // Слоты строки собирает чистый tlItemView (исполняется в node тестом
      // test_frontend_timeline.py) — здесь только HTML: escHtml + классы.
      // Ничего не теряем: время — в строке даты, зал — .tl-place,
      // «размещено» — отдельной самой тихой строкой .tl-meta.
      const v=tlItemView(it,дниTl[i]);
      const мод=v.срочность==='today'?' tl-upcoming-today'
        :v.срочность==='soon'?' tl-upcoming-soon'
        :v.срочность==='future'?' tl-upcoming':'';
      return (i===водораздел&&водораздел>0?'<div class="tl-divider"><span>уже было</span></div>':'')
        +`<div class="tl-item tl-${it.kind}${i===0?' tl-recent':''}${мод}">`
        +`<div class="tl-date">${escHtml(v.дата)}`
          +(v.время?`<span class="tl-time"> · ${escHtml(v.время)}</span>`:'')
          +(v.штамп?`<span class="tl-stamp">, ${escHtml(v.штамп)}</span>`:'')
          +(v.бейдж?` <span class="tl-rel">${escHtml(v.бейдж)}</span>`:'')
        +`</div>`
        +`<div class="tl-text">${escHtml(v.шапка)}</div>`
        +(v.подробности?`<div class="tl-detail">${escHtml(v.подробности)}</div>`:'')
        +(v.место?`<div class="tl-place">${escHtml(v.место)}</div>`:'')
        +(v.размещено?`<div class="tl-meta">${escHtml(v.размещено)}</div>`:'')
        +`</div>`;
    }).join('')+'</div>';
  }else if(bankEventsPending(c)){
    // Хроника bank-дела едет отдельным ленивым файлом (см. ensureBankEvents,
    // запускается из openDrawer) — вместо «Нет событий» показываем ожидание.
    timelineHtml='<div class="tl-empty tl-loading">Хронология загружается…</div>';
  }else{
    timelineHtml=`<div class="tl-empty">${hasMultiStage?'Нет событий по этой инстанции':'Нет событий'}</div>`;
  }

  // Notes (локальные + исходные)
  const localNote=userNotes[c.caseNumber]||'';
  const originalNote=c.notes||'';

  // Tabs — рендерим если открыто ≥2 стадий. Порядок FI → Ап. → Кассация
  // (хронологический). Для дел в кассации без апелляции (discovery)
  // получаем 2 вкладки FI + Кассация.
  let tabsHtml='';
  if(hasMultiStage){
    let tabs='';
    if(hasFi)tabs+=`<button class="drawer-tab tab-fi ${drawerStage==='fi'?'active':''}" onclick="setDrawerStage('fi')"><span class="tab-badge">1 инст.</span><span class="tab-num">${escHtml(c._fi.case_number)}</span></button>`;
    if(hasAp)tabs+=`<button class="drawer-tab tab-ap ${drawerStage==='ap'?'active':''}" onclick="setDrawerStage('ap')"><span class="tab-badge">Апелляция</span><span class="tab-num">${escHtml(c._ap.case_number)}</span></button>`;
    if(hasCs)tabs+=`<button class="drawer-tab tab-cs ${drawerStage==='cs'?'active':''}" onclick="setDrawerStage('cs')"><span class="tab-badge">Кассация</span><span class="tab-num">${escHtml(c._cs.case_number)}</span></button>`;
    tabsHtml=`<div class="drawer-tabs">${tabs}</div>`;
  }

  const dr=document.getElementById('drawer');
  dr.innerHTML=`
    <div class="drawer-header">
      <div class="drawer-nav">
        <button class="drawer-nav-btn" onclick="drawerNav(-1)" ${idx<=0?'disabled':''} title="Предыдущее (←)"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round"><polyline points="15 18 9 12 15 6"/></svg></button>
        <button class="drawer-nav-btn" onclick="drawerNav(1)" ${idx<0||idx>=totalFiltered-1?'disabled':''} title="Следующее (→)"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round"><polyline points="9 18 15 12 9 6"/></svg></button>
      </div>
      <div class="drawer-title">
        <div class="dt-main">${escHtml(c.caseNumber.split('(')[0].trim())} ${watchBtnHtml(c)}</div>
      </div>
      <button class="drawer-close btn-x" onclick="closeDrawer()" title="Закрыть (Esc)" aria-label="Закрыть">${ICON_X}</button>
    </div>
    <div class="drawer-body">
      <div class="drawer-hero">
        <div class="hero-meta">${stageBadge}${pendingAppealBadge(c)}${objectionsBadgeHtml(c)}${defaultJudgmentBadgeHtml(c)}${writBadgeHtml(c)}${awaitingWritBadgeHtml(c)}${writWaivedBadgeHtml(c)}${roleBadge}${isNew?'<span class="badge-new">Новое</span>':''}${viewArchived(c)?'<span class="badge-archived">Архив</span>':''}</div>
        <div class="hero-parties">
          <div class="party-row"><span class="p-tag">Истец</span><span>${plHtml}${vm.plaintiffIsAppellant?' <span class="badge badge-appellant badge-compact">Апеллянт</span>':''}${vm.plaintiffIsCassator?' <span class="badge badge-cassator badge-compact">Кассатор</span>':''}</span></div>
          <div class="party-row"><span class="p-tag">Ответ.</span><span>${dfHtml}${vm.defendantIsAppellant?' <span class="badge badge-appellant badge-compact">Апеллянт</span>':''}${vm.defendantIsCassator?' <span class="badge badge-cassator badge-compact">Кассатор</span>':''}</span></div>
        </div>
        ${c.category?`<div class="hero-category"><span class="hc-label">Категория:</span> ${escHtml(c.category)}</div>`:''}
      </div>

      ${tabsHtml}

      ${drawerFreshnessHtml(stageData)}
      ${complaintVerificationHtml(c)}

      <div class="drawer-section">
        <div class="drawer-section-title">Ключевые даты</div>
        ${keyDates}
      </div>

      ${(drawerStage==='fi'||!hasMultiStage)?buildWritsSectionHtml(c):''}

      <div class="drawer-section">
        <div class="drawer-section-title">${drawerStage==='fi'?'Первая инстанция':drawerStage==='ap'?'Апелляция':drawerStage==='cs'?'Кассация':'Суд и состав'}</div>
        ${courtSection}
      </div>

      ${buildActAnalysisSectionHtml(c)}

      <div class="drawer-section">
        <div class="drawer-section-title">Хронология${стадияПодпись}</div>
        ${timelineHtml}
      </div>

      ${originalNote?`<div class="drawer-section"><div class="drawer-section-title">Заметки из таблицы</div><div class="drawer-notes-orig">${escHtml(originalNote)}</div></div>`:''}

      <div class="drawer-section">
        <div class="drawer-section-title">Локальная заметка</div>
        <textarea class="notes-edit" id="notes-edit" placeholder="Ваши заметки (сохраняются в браузере)..." oninput="saveLocalNote('${escHtml(c.caseNumber).replace(/'/g,'&#39;')}',this.value)">${escHtml(localNote)}</textarea>
      </div>
    </div>
    <div class="drawer-footer">
      <button class="btn-secondary btn-watch ${isWatchedCase(c)?'on':''}" onclick="toggleWatchFromDrawer(this,'${escHtml(caseCanonId(c)).replace(/'/g,'&#39;')}')"><span class="btn-watch-star">${isWatchedCase(c)?'★':'☆'}</span><span class="btn-watch-label">${isWatchedCase(c)?'Не отслеживать':'Отслеживать'}</span></button>
      ${courtLink?`<a class="btn-primary btn-primary-stretch" href="${escHtml(courtLink)}" target="_blank" rel="noopener"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round"><path d="M18 13v6a2 2 0 01-2 2H5a2 2 0 01-2-2V8a2 2 0 012-2h6"/><polyline points="15 3 21 3 21 9"/><line x1="10" y1="14" x2="21" y2="3"/></svg>Карточка дела</a>`:''}
    </div>
  `;
}

function saveLocalNote(num,val){
  if(val&&val.trim()){userNotes[num]=val;}else{delete userNotes[num];}
  try{localStorage.setItem(NOTES_KEY,JSON.stringify(userNotes));}catch(e){}
}

/* ========== Mobile Cards ========== */
function renderMobileCards(){
  if(!filteredCases.length){
    const empty=emptyCasesCopy();
    document.getElementById('mobile-cards').innerHTML=`<div class="empty-state"><p>${empty.title}</p>${empty.detail?`<span>${empty.detail}</span>`:''}</div>`;
    return;
  }
  // Те же группы что и в desktop-таблице — рендерим только при relevance-сортировке.
  let prevGroup=null;
  const newCount=filteredCases.slice(0,crossStartIdx()).filter(x=>isNewCase(x)&&!isCaseRead(x)).length;
  document.getElementById('mobile-cards').innerHTML=filteredCases.slice(0,renderLimit).map((c,idx)=>{
    let groupHeader='';
    // Каждая область глобального поиска получает свой заголовок (зеркало
    // renderTable); обычная relevance-группировка внутри хвоста подавлена.
    const searchGroup=searchGroupAt(idx);
    if(searchGroup){
      groupHeader=`<div class="mc-group-header gh-cross"><span class="group-dot"></span>Раздел «${searchGroup.label}» (${searchGroup.count})</div>`;
    }
    else if(sortField==='relevance'&&idx<crossStartIdx()){
      const archived=caseArchived(c);
      const isNew=isNewCase(c);
      const isUnread=isNew&&!isCaseRead(c);
      const grp=isUnread?'new':archived?'archive':(c.status==='decided'||c.status==='returned')?'decided':c.nextDate?'upcoming':'awaiting';
      if(grp!==prevGroup){
        const headers={
          new:`Новые дела (${newCount})`,
          upcoming:'С назначенной датой',
          awaiting:'Поступили, дата не назначена',
          decided:'Рассмотренные',
          archive:'Архив',
        };
        const label=headers[grp];
        if(label&&(grp==='new'||prevGroup)){
          groupHeader=`<div class="mc-group-header gh-${grp}"><span class="group-dot"></span>${label}</div>`;
        }
        prevGroup=grp;
      }
    }
    const _cardHtml=(()=>{
    const vm=prepareCaseViewModel(c);
    const isNew=isNewCase(c);
    const isUnread=isNew&&!isCaseRead(c);
    const rc=vm.roleClass;
    const accent=rowAccent(c);

    const newBadge=isUnread?'<span class="badge-new">Новое</span>':'';
    const archived=viewArchived(c)?'<span class="badge-archived">Архив</span>':'';
    const stageBadge=stageBadgeHtml(c);
    const pendingBadge=pendingAppealBadge(c);
    // Третье лицо: на кассац. стадии — «Кассатор» если Сбер кассатор; иначе
    // на других стадиях — «Апеллянт» если Сбер апеллянт (старая логика).
    // Кассатор-не-банк вешается на строку стороны через vm.*IsCassator.
    const thirdSuffixBadge=vm.isCassStage
      ?(c.cassAppellantIsBank?' <span class="badge badge-cassator">Кассатор</span>':'')
      :(c.appellant==='bank'?' <span class="badge badge-appellant">Апеллянт</span>':'');
    const thirdBadge=rc==='third'?`<span class="badge badge-third">Сбер 3-е лицо</span>${thirdSuffixBadge}`:'';

    const appBadge=' <span class="badge badge-appellant badge-compact">Апеллянт</span>';
    const cassBadge=' <span class="badge badge-cassator badge-compact">Кассатор</span>';
    const plHtml=highlightSberbank(shortParty(c.plaintiff))
      +(vm.plaintiffIsAppellant?appBadge:'')
      +(vm.plaintiffIsCassator?cassBadge:'');
    const dfHtml=highlightSberbank(shortParty(c.defendant))
      +(vm.defendantIsAppellant?appBadge:'')
      +(vm.defendantIsCassator?cassBadge:'');

    // Суд + судья той же инстанции — как в «Ближайших заседаниях».
    // Тултип — полные имена (метка сжата shortCourt'ом и инициалами);
    // filter(Boolean) — против висячего « · » у дел без судьи.
    const courtLine=courtLabel(c);
    const courtJudgeFull=courtJudge(c);
    const courtJudgeShort=courtJudgeFull?' · '+shortName(courtJudgeFull):'';
    const courtTip=[courtTitle(c),courtJudgeFull].filter(Boolean).join(' · ');
    const hearingHtml=buildHearingHtml(c,vm,{compact:true});
    const stateHtml=buildStateHtml(c,vm,{compact:true});
    const trackLine=mcTrackLineHtml(c);

    const cardClass=['mobile-card',isUnread?'card-new':'',accent].filter(Boolean).join(' ');
    const caseNumEsc=escHtml(c.caseNumber).replace(/'/g,'&#39;');
    const drawerIdEsc=escHtml(caseCanonId(c)).replace(/'/g,'&#39;');

    return `<div class="${cardClass}" role="button" tabindex="0" ${KBD_ACT} onclick="openDrawer('${drawerIdEsc}')">
      <div class="mc-top">
        ${watchBtnHtml(c)}
        <span class="mc-case">${escHtml(c.caseNumber)}</span>
        <span class="mc-badges">${writShieldIconHtml(c)}${stageBadge}${newBadge}${archived}</span>
      </div>
      ${pendingBadge?`<div class="mc-pending">${pendingBadge}</div>`:''}
      ${courtLine?`<div class="mc-court-label" title="${escHtml(courtTip)}">${escHtml(courtLine)}${escHtml(courtJudgeShort)}</div>`:''}
      ${thirdBadge?`<div class="mc-third">${thirdBadge}</div>`:''}
      <div class="mc-parties">
        <div class="mc-party"><span class="mc-party-tag">и:</span><span class="mc-party-name">${plHtml}</span></div>
        <div class="mc-party"><span class="mc-party-tag">о:</span><span class="mc-party-name">${dfHtml}</span></div>
      </div>
      <div class="mc-bottom">
        <div class="mc-state">${stateHtml}</div>
        <div class="mc-hearing">${hearingHtml}${trackLine?`<div class="mc-track">${trackLine}</div>`:''}</div>
      </div>
    </div>`;
    })();
    return groupHeader+_cardHtml;
  }).join('')+showMoreRowHtml('cards');
  observeShowMore();
}

/* ========== Keyboard navigation ========== */
function focusRowAt(idx){
  if(!filteredCases.length)return;
  focusedRowIdx=Math.max(0,Math.min(idx,filteredCases.length-1));
  renderTable();
  const num=filteredCases[focusedRowIdx]?.caseNumber;
  if(!num)return;
  const row=document.querySelector(`tr[data-case="${CSS.escape(num)}"]`);
  if(row&&row.scrollIntoView)row.scrollIntoView({block:'nearest',behavior:'smooth'});
}

function onGlobalKeydown(e){
  const t=e.target;
  const tag=(t&&t.tagName||'').toLowerCase();
  const isEditable=tag==='input'||tag==='textarea'||tag==='select'||(t&&t.isContentEditable);
  const drawerOpen=!!activeCaseNumber;

  // Esc: сначала закрываем drawer, иначе снимаем фокус с инпута
  if(e.key==='Escape'){
    if(drawerOpen){e.preventDefault();closeDrawer();return;}
    if(isEditable&&t.blur){t.blur();return;}
    return;
  }

  // `/` — фокус в поиск (если не редактируем поле)
  if(e.key==='/'&&!isEditable&&!e.metaKey&&!e.ctrlKey&&!e.altKey){
    const s=document.getElementById('search-input');
    if(s){e.preventDefault();s.focus();s.select&&s.select();}
    return;
  }

  if(isEditable)return;

  // Drawer открыт: ←/→ — соседние дела
  if(drawerOpen){
    if(e.key==='ArrowLeft'){e.preventDefault();drawerNav(-1);return;}
    if(e.key==='ArrowRight'){e.preventDefault();drawerNav(1);return;}
    return;
  }

  // Таблица: ↑/↓ — перемещение, Enter/Space — открыть drawer
  if(e.key==='ArrowDown'){
    e.preventDefault();
    focusRowAt(focusedRowIdx<0?0:focusedRowIdx+1);
    return;
  }
  if(e.key==='ArrowUp'){
    e.preventDefault();
    focusRowAt(focusedRowIdx<0?0:focusedRowIdx-1);
    return;
  }
  if((e.key==='Enter'||e.key===' ')&&focusedRowIdx>=0&&focusedRowIdx<filteredCases.length){
    // Фокус на интерактивном элементе (звезда ★, ссылка, div-«кнопка») —
    // Enter/Space обрабатывает он сам, не дублируем открытием drawer
    // сфокусированной строки.
    if(e.target&&e.target.closest&&e.target.closest('button,a,[role="button"]'))return;
    e.preventDefault();
    openDrawer(filteredCases[focusedRowIdx].caseNumber);
    return;
  }
}

/* ========== Boot ========== */
window.addEventListener('DOMContentLoaded',()=>{init();document.addEventListener('keydown',onGlobalKeydown);setupDrawerSwipe();
  // Профиль синхронизации подписок: подтянуть общий набор (fire-and-forget)
  // и подсветить кнопку шапки. Гонка с canonicalizeWatchlistSet безопасна —
  // принятие идемпотентно (canonCaseNumber), допуш решает LWW.
  setupMoveNotice();
  try{loadProfileWatchlist();}catch(_){/* профильных функций нет — легаси */}
  try{updateSyncButton();}catch(_){}
  // Deep-link из QR (?pair=<код>) — после loadProfileWatchlist: гард «уже
  // связано» должен видеть актуальную связку.
  try{maybeHandlePairParam();}catch(_){}
  // Счётчик посещений — фоном и последним: сервисный канал не должен
  // задерживать первый экран.
  try{pingVisit();}catch(_){}
  // «Что нового» — с задержкой, чтобы страница успела отрисоваться и анонс
  // не спорил с экраном загрузки; при переходе по ?pair= не показываем —
  // пользователь занят связыванием, анонс дождётся следующего открытия.
  setTimeout(()=>{try{
    const sync=document.getElementById('sync-sheet');
    if(!(sync&&sync.classList.contains('open')))maybeShowWhatsNew();
  }catch(_){}},1600);
});

/* ========== Mobile swipe-to-close drawer ========== */
function setupDrawerSwipe(){
  const dr=document.getElementById('drawer');
  const scrim=document.getElementById('drawer-scrim');
  if(!dr)return;
  let startX=0,startY=0,startT=0,dx=0,dragging=false,decided=false,horizontal=false,width=0;
  dr.addEventListener('touchstart',(e)=>{
    if(window.innerWidth>768)return;
    if(!dr.classList.contains('open'))return;
    const t=e.touches[0];
    startX=t.clientX;startY=t.clientY;startT=Date.now();
    dx=0;dragging=true;decided=false;horizontal=false;
    width=dr.offsetWidth||window.innerWidth;
  },{passive:true});
  dr.addEventListener('touchmove',(e)=>{
    if(!dragging)return;
    const t=e.touches[0];
    const ddx=t.clientX-startX, ddy=t.clientY-startY;
    if(!decided){
      if(Math.abs(ddx)<8&&Math.abs(ddy)<8)return;
      horizontal=Math.abs(ddx)>Math.abs(ddy);
      decided=true;
      if(horizontal){dr.style.transition='none';}
      else{dragging=false;return;}
    }
    if(!horizontal)return;
    dx=Math.max(0,ddx);
    dr.style.transform=`translateX(${dx}px)`;
    if(scrim)scrim.style.opacity=String(Math.max(0,1-dx/width));
    e.preventDefault();
  },{passive:false});
  const end=()=>{
    if(!dragging)return;
    dragging=false;
    if(!horizontal){return;}
    dr.style.transition='';
    const dt=Date.now()-startT;
    const velocity=dx/Math.max(1,dt);
    const shouldClose=dx>width*0.33||velocity>0.5;
    dr.style.transform='';
    if(scrim)scrim.style.opacity='';
    if(shouldClose)closeDrawer();
  };
  dr.addEventListener('touchend',end);
  dr.addEventListener('touchcancel',end);
}
// ⚠️ Здесь жила механика липкой шапки: syncHeaderHeight писал высоту в CSS
// --header-h (по нему липкая полоса списка вставала ПОД шапку), а обработчик
// scroll вешал класс .scrolled (шапка сжималась с 73 до 69px). С 14.08.2026
// шапка на телефоне статична (styles.css, мобильный блок), полоса липнет к
// top:0, а на десктопе высота шапки не нужна вовсе — потребителей у обоих
// механизмов не осталось, и обработчик scroll снят целиком. Не возвращать
// без CSS-правила, которое реально читает --header-h.
// Мобильный toolbar — плавающая стеклянная плашка, фиксированная и не
// скрывается: к шапке отношения не имеет.
window.addEventListener('resize', () => { fitCounter(); }, { passive: true });

// Когда на мобиле всплывает экранная клавиатура — `position:fixed` toolbar
// остаётся на нижней границе layout-viewport и оказывается под клавиатурой,
// так что инпут поиска не виден. Через visualViewport приподнимаем toolbar
// на высоту клавиатуры (= window.innerHeight − visualViewport.height) и сразу
// скроллим инпут в видимую область.
(function setupKeyboardAwareToolbar(){
  const vv = window.visualViewport;
  if (!vv) return;
  const tb = () => document.querySelector('.toolbar');
  function update(){
    const t = tb();
    if (!t) return;
    // obscured — высота нижней «закрытой» области (клавиатура + system-UI).
    // Считается одинаково на iOS Safari, iOS PWA и Android Chrome.
    const obscured = Math.max(0, window.innerHeight - vv.height - vv.offsetTop);
    if (obscured > 80) {
      // Тулбар прибит к низу окна через bottom: var(--floating-bottom).
      // Чтобы его нижний край оказался на 2px выше верха клавиатуры,
      // сдвигаем на (obscured − fb + 2). fb читаем уже вычисленным
      // (parseFloat на самой переменной вернул бы NaN — там max(...)).
      const fb = parseFloat(getComputedStyle(t).bottom) || 0;
      const lift = obscured - fb + 2;
      t.style.transform = `translateY(${-lift}px)`;
      t.classList.add('kb-open');
    } else {
      t.style.transform = '';
      t.classList.remove('kb-open');
    }
  }
  vv.addEventListener('resize', update);
  vv.addEventListener('scroll', update);
  document.addEventListener('focusin', (e) => {
    if (e.target && e.target.id === 'search-input') {
      // Дать клавиатуре открыться, потом подвинуть toolbar и проскроллить.
      setTimeout(() => { update(); e.target.scrollIntoView({block:'center', behavior:'smooth'}); }, 250);
    }
  });
  document.addEventListener('focusout', (e) => {
    if (e.target && e.target.id === 'search-input') {
      setTimeout(update, 250);
    }
  });
})();

// ── PWA: Service Worker + Web Push ───────────────────────────────────────────

// Пер-инстансные значения (Worker URL + VAPID public key) живут в
// region_front.js (window.REGION_FRONT) — форк территории правит ТОЛЬКО его,
// app.js остаётся общим и merge из эталона не конфликтует. Значения ниже —
// фолбэк ХМАО-инстанса (если region_front.js не подключён/не загрузился).
const _RF = (typeof window !== 'undefined' && window.REGION_FRONT) || {};

// VAPID-публичный ключ (открытый, не секретный — встраивается в клиент).
// Приватный ключ хранится только в GitHub Secrets (VAPID_PRIVATE_KEY).
const VAPID_PUBLIC_KEY = _RF.VAPID_PUBLIC_KEY || 'BOQM36gf407_Ebe_r-eDOJ8pjrlhhFlNefhwzmZMRdpgj6DPogIkmcWWxzoeDSlK9fzdNanoMYBLEQfKHg9cHNU';

// Без явного адреса территории синхронизация выключена.
// Старая закэшированная конфигурация могла содержать сторонний резервный адрес.
// На него нельзя отправлять токены профилей.
const PUSH_WORKER_URL = _RF.PUSH_WORKER_URL || '';
const nativeApiOrigin = PUSH_WORKER_URL.replace(/^https:\/\/api-/, 'https://api2-');
const nativeSite = /^https:\/\/api2-(hmao|ural|bashkortostan|tyumen)\.delosud\.ru$/.test(nativeApiOrigin)
  && location.origin === nativeApiOrigin && location.pathname.startsWith('/site/');
const WORKER_HOSTS = PUSH_WORKER_URL
  ? nativeSite ? [nativeApiOrigin + '/site-api'] : [PUSH_WORKER_URL].concat(
      (Array.isArray(_RF.PUSH_WORKER_FALLBACKS) ? _RF.PUSH_WORKER_FALLBACKS : [])
        .filter((h) => h && h === nativeApiOrigin && h !== PUSH_WORKER_URL)
    )
  : [];
let _workerHostIdx = 0;        // sticky: последний ОТВЕТИВШИЙ адрес сессии
let _workerHostProbed = false; // какой-то адрес уже отвечал в этой сессии

async function _workerFetchOne(url, init, timeoutMs) {
  const ctrl = new AbortController();
  const t = setTimeout(() => ctrl.abort(), timeoutMs);
  try {
    return await fetch(url, Object.assign({}, init, { signal: ctrl.signal }));
  } finally {
    clearTimeout(t);
  }
}

async function workerFetch(path, init, opts) {
  const o = opts || {};
  const timeoutMs = o.timeoutMs || FETCH_TIMEOUT_MS;
  if (!WORKER_HOSTS.length) throw new Error('worker disabled'); // за гардами PUSH_WORKER_URL сюда не попасть
  // failover:false — только текущий sticky-адрес, без перебора: для
  // НЕидемпотентных путей связывания (см. ensureWorkerHost) повтор на второй
  // адрес при потерянном ответе создал бы дубль (профиль-сирота в KV).
  const hosts = o.failover === false
    ? [WORKER_HOSTS[_workerHostIdx % WORKER_HOSTS.length]]
    : WORKER_HOSTS.map((_, i) => WORKER_HOSTS[(_workerHostIdx + i) % WORKER_HOSTS.length]);
  let lastErr = null;
  for (const host of hosts) {
    try {
      const r = await _workerFetchOne(host + path, init, timeoutMs);
      _workerHostIdx = WORKER_HOSTS.indexOf(host);
      _workerHostProbed = true;
      return r;
    } catch (e) {
      lastErr = e;
    }
  }
  throw lastErr || new Error('worker unreachable');
}

// Одноразовый на сессию выбор живого адреса ПЕРЕД неидемпотентными путями
// связывания: /profile/link-code без profile_id создаёт НОВЫЙ профиль на
// каждый вызов, /profile/link сжигает код — их нельзя ретраить, поэтому
// адрес проверяется заранее дешёвым GET / (Worker отвечает 404 — «жив»,
// KV не трогается). Успех любого workerFetch тоже ставит probed.
async function ensureWorkerHost() {
  if (_workerHostProbed || WORKER_HOSTS.length < 2) return;
  try {
    await workerFetch('/', { method: 'GET' }, { timeoutMs: 4000 });
  } catch (_) { /* все адреса молчат — основной POST упадёт в свой catch */ }
}

// Бейдж региона — сразу при загрузке (по REGION_FRONT/фолбэку), не дожидаясь
// cases.json: у свежего форка данные пусты, а регион в шапке уже нужен.
updateRegionBadge();

// ── Счётчик посещений (31.08.2026) ─────────────────────────────────────────
// Вопрос «пользуются ли дашбордом коллеги» ответа не имел вовсе: страница
// живёт на GitHub Pages (логов доступа GitHub не даёт), а Worker при обычном
// визите не получал НИ ОДНОГО запроса — /subscribe летит только у уже
// существующей push-подписки, /profile/get только при связке устройств, сами
// данные грузятся с Pages мимо Worker'а. Пинг это чинит: один POST на визит,
// не чаще раза в 30 минут.
//
// Счёт АНОНИМНЫЙ (решение юриста): vid — случайный идентификатор БРАУЗЕРА, с
// подпиской, профилем и именем не связан, наружу из KV целиком не выходит.
// ⚠️ Ключ ОБЯЗАН идти через lsKey: обе территории живут на одном origin
// selivanovas.github.io, и без неймспейса одно устройство считалось бы тем же
// самым на ХМАО и на Урале (та же грабля, из-за которой неймспейсятся звёзды).
const VISIT_ID_KEY = lsKey('visit_id');
const VISIT_PING_KEY = lsKey('visit_pinged_at');
const VISIT_PING_GAP_MS = 30 * 60 * 1000;

function getVisitId(){
  try{
    let v = localStorage.getItem(VISIT_ID_KEY);
    if(v) return v;
    // crypto.randomUUID нет в Safari < 15.4 — у коллег встречаются старые
    // корпоративные телефоны, и без фолбэка они не считались бы вовсе.
    if(crypto.randomUUID) v = crypto.randomUUID();
    else {
      const b = new Uint8Array(16); crypto.getRandomValues(b);
      v = Array.from(b, x => x.toString(16).padStart(2,'0')).join('');
    }
    localStorage.setItem(VISIT_ID_KEY, v);
    return v;
  }catch(_){ return ''; } // localStorage недоступен (инкогнито) — не считаем
}

// Фоновый пинг: страницу не блокирует, ошибку глотает. Упавший счётчик не
// должен ни ломать дашборд, ни сорить в консоль на каждой офлайн-загрузке.
async function pingVisit(){
  try{
    if(!WORKER_HOSTS.length) return;   // территория без Worker'а
    if(!navigator.onLine) return;      // офлайн-PWA: запрос заведомо мимо
    const now = Date.now();
    const last = Number(localStorage.getItem(VISIT_PING_KEY) || 0);
    if(last && now - last < VISIT_PING_GAP_MS) return;
    const v = getVisitId();
    if(!v) return;
    let own = 0;
    try{ if(localStorage.getItem(OWNER_SECRET_KEY)) own = 1; }catch(_){}
    // Штамп ставим ДО запроса: с лежащим Worker'ом иначе уходил бы пинг на
    // каждую перезагрузку страницы.
    localStorage.setItem(VISIT_PING_KEY, String(now));
    // Content-Type: text/plain — CORS-safelisted, браузер не шлёт preflight
    // OPTIONS, и визит стоит один запрос вместо двух. failover разрешён:
    // пинг идемпотентен (в отличие от /profile/link-code, см. ensureWorkerHost).
    await workerFetch('/visit', {
      method:'POST',
      headers:{'Content-Type':'text/plain'},
      body: JSON.stringify({v: v, own: own})
    }, {timeoutMs: 4000});
  }catch(_){ /* сервисный канал: его сбой юристу не виден и виден быть не должен */ }
}

// ── Watchlist: персональный набор отслеживаемых дел ────────────────────────
// Хранится локально (Set в памяти + localStorage) и синхронизируется с
// записью push-подписки в Cloudflare KV. Используется на бэке, чтобы слать
// push только по делам, отмеченным юристом. Пустой watchlist = «всё подряд».
const WATCHLIST_KEY = lsKey('watchlist_v1');
const WATCHLIST_HINT_KEY = lsKey('watchlist_hint_shown');
// Раздел «Мои»: показывает только отслеживаемые (★) дела обеих картотек.
// Он видим и доступен при пустом watchlist — там показывается подсказка.
const FILTER_MINE_KEY = lsKey('filter_mine_v1');
let watchlist = new Set();
try {
  // bare-нормализация на чтении: до v98 в ключе могли лежать сырые формы
  // («2-193/2026 (2-1133/2025;)»). Полная канонизация по карте алиасов —
  // после загрузки данных (canonicalizeWatchlistSet в renderAll).
  watchlist = new Set(
    (JSON.parse(localStorage.getItem(WATCHLIST_KEY) || '[]') || [])
      .map(bareCaseNumber).filter(Boolean)
  );
} catch (_) { watchlist = new Set(); }
let filterMineActive = false;
try {
  // Только явный выбор юриста (клик по чипу «★ Мои»). Автовключения нет:
  // при подписке на несколько дел подряд фильтр не должен срезать
  // таблицу — иначе юрист, поставивший первую звезду, не видит дальше
  // остальные дела для подписки.
  let stored = localStorage.getItem(FILTER_MINE_KEY);
  // Миграция с расщеплённого состояния (до v98): явный выбор «Мой» жил в
  // digest_view_v1, а filter_mine_v1 мог отсутствовать — переносим один раз
  // (ключ digest_view_v1 больше нигде не читается и не пишется).
  if (stored === null && localStorage.getItem(lsKey('digest_view_v1')) === 'mine') {
    stored = 'true';
    localStorage.setItem(FILTER_MINE_KEY, 'true');
  }
  filterMineActive = stored === 'true';
} catch (_) { filterMineActive = false; }

let watchlistSyncTimer = null;

// ── Профиль синхронизации звёзд (multi-device watchlist) ───────────────────
// Устройства одного юриста связываются коротким кодом в профиль
// (profile:<uuid> в KV Worker'а): звёзды общие, снятие зеркалится на все
// устройства. Связку хранит localStorage устройства — push-подписка НЕ
// обязательна (профильный путь работает и там, где уведомления не
// разрешены). LWW: Worker штампует updated_at (мс) на каждой принятой записи
// набора; клиент хранит последний увиденный штамп (base_ts) и шлёт его с
// каждой записью — устаревший даёт 409 с серверным набором, поверх которого
// накатываются тоглы текущей сессии (profileSessionOps).
const PROFILE_ID_KEY = lsKey('profile_id');
const PROFILE_BASE_TS_KEY = lsKey('profile_base_ts');
const PROFILE_DIRTY_KEY = lsKey('profile_dirty'); // '1' = есть недопушенные правки
const PROFILE_OPS_KEY = lsKey('profile_ops');
// Тоглы с последнего ПОДТВЕРЖДЁННОГО синка: canon → 'add'|'del'. Буфер для
// 409-merge и гонки «ответ пришёл, пока юрист кликал». Персистится: dirty-флаг
// переживал перезагрузку, а сами тоглы — нет, и 409-merge после перезагрузки
// накатывал ПУСТОЙ буфер, молча глотая недопушенные правки (разбор 26.08.2026).
function _loadProfileOps() {
  try {
    const raw = JSON.parse(localStorage.getItem(PROFILE_OPS_KEY) || '[]');
    return new Map(
      (Array.isArray(raw) ? raw : []).filter(
        (p) => Array.isArray(p) && p.length === 2 && (p[1] === 'add' || p[1] === 'del')
      )
    );
  } catch (_) { return new Map(); }
}
function _saveProfileOps() {
  try {
    if (profileSessionOps.size) {
      localStorage.setItem(PROFILE_OPS_KEY, JSON.stringify([...profileSessionOps]));
    } else {
      localStorage.removeItem(PROFILE_OPS_KEY);
    }
  } catch (_) {}
}
let profileSessionOps = _loadProfileOps();

function getProfileId() {
  try { return localStorage.getItem(PROFILE_ID_KEY) || ''; } catch (_) { return ''; }
}
function getProfileBaseTs() {
  try { return Number(localStorage.getItem(PROFILE_BASE_TS_KEY)) || 0; } catch (_) { return 0; }
}
function setProfileBaseTs(ts) {
  try { localStorage.setItem(PROFILE_BASE_TS_KEY, String(Number(ts) || 0)); } catch (_) {}
}
function markProfileDirty() {
  try { localStorage.setItem(PROFILE_DIRTY_KEY, '1'); } catch (_) {}
  updateSyncButton(); // точка «есть неотправленное» на кнопке 🔗
}
function clearProfileDirty() {
  try { localStorage.removeItem(PROFILE_DIRTY_KEY); } catch (_) {}
  updateSyncButton();
}
function isProfileDirty() {
  try { return localStorage.getItem(PROFILE_DIRTY_KEY) === '1'; } catch (_) { return false; }
}
function setProfileLink(id, updatedAt) {
  try {
    // Переезд на ДРУГОЙ профиль (связка кодом с чужим устройством): кэш
    // календарного токена принадлежит покинутому профилю — без сброса модалка
    // показывала бы рабочую ссылку на календарь со СТАРЫМ watchlist.
    const prev = localStorage.getItem(PROFILE_ID_KEY) || '';
    if (prev && prev !== String(id)) clearCalFeedToken();
    localStorage.setItem(PROFILE_ID_KEY, String(id));
    localStorage.setItem(PROFILE_BASE_TS_KEY, String(Number(updatedAt) || 0));
    localStorage.removeItem(PROFILE_DIRTY_KEY);
  } catch (_) {}
  updateSyncButton();
}
function clearProfileLink() {
  try {
    localStorage.removeItem(PROFILE_ID_KEY);
    localStorage.removeItem(PROFILE_BASE_TS_KEY);
    localStorage.removeItem(PROFILE_DIRTY_KEY);
  } catch (_) {}
  profileSessionOps.clear();
  _saveProfileOps();
  clearCalFeedToken(); // календарная ссылка принадлежит покинутому профилю
  updateSyncButton();
}
// Точка .pending на шестерёнке шапки (#btn-settings) — есть недопушенные
// правки ★ (Worker недоступен/офлайн); только у связанных устройств: без
// профиля dirty-флаг никогда не снимается (легаси-путь его не чистит) и точка
// горела бы вечно. Зелёной подсветки «связано» у шестерёнки нет — статус
// живёт строкой в шторке «Настройки» (03.09.2026: кнопка 🔗 из шапки
// переехала за ⚙ вместе с колокольчиком push и календарём).
function updateSyncButton() {
  const btn = document.getElementById('btn-settings');
  if (!btn) return;
  const pid = !!getProfileId();
  btn.classList.toggle('pending', pid && isProfileDirty());
  // Открытая шторка настроек показывает тот же статус строкой.
  const sheet = document.getElementById('settings-sheet');
  if (sheet && sheet.classList.contains('open')) renderSettingsSheet();
}

// ── Календарный фид (webcal): токен подписки «Мои заседания» ───────────────
// Локальный ключ — только КЭШ для мгновенного рендера модалки; источник
// истины — поле feed_token профиля в KV (выдаёт POST /profile/calendar-token,
// повторный вызов идемпотентен и вернёт тот же токен).
const CAL_FEED_TOKEN_KEY = lsKey('cal_feed_token');
function getCalFeedToken() {
  try { return localStorage.getItem(CAL_FEED_TOKEN_KEY) || ''; } catch (_) { return ''; }
}
function setCalFeedToken(t) {
  try { localStorage.setItem(CAL_FEED_TOKEN_KEY, String(t)); } catch (_) {}
}
function clearCalFeedToken() {
  try { localStorage.removeItem(CAL_FEED_TOKEN_KEY); } catch (_) {}
}
// ⚠️ Ссылка строится от ОСНОВНОГО адреса территории (PUSH_WORKER_URL), а не
// от sticky-фолбэка workerFetch: она живёт в календаре юриста месяцами и
// должна указывать на канонический хост, а не на запасной.
function calFeedHttpsUrl(token) {
  return PUSH_WORKER_URL + '/calendar/' + token + '.ics';
}
function calFeedWebcalUrl(token) {
  return calFeedHttpsUrl(token).replace(/^https:/, 'webcal:');
}
// Ссылка «добавить по URL» Google Календаря: открывает его сразу с диалогом
// «Добавить этот календарь?» — путь Android/Windows, где webcal: не подхвачен.
function calFeedGoogleUrl(token) {
  return 'https://calendar.google.com/calendar/render?cid='
    + encodeURIComponent(calFeedWebcalUrl(token));
}
// Платформы Apple понимают webcal:— системный диалог «Подписаться на
// календарь» (iPhone/iPad и Mac с Calendar.app). Тот же детект, что у
// детекта iOS в setupPushNotifications.
function calIsApplePlatform() {
  const ua = navigator.userAgent || '';
  return /iPad|iPhone|iPod|Macintosh/.test(ua);
}

// ── Канонизация номеров дел (зеркало wnBuildAliasToCanonical в worker.js) ──
// Watchlist хранит ТОЛЬКО канонические bare-id: bare(rawId) — ту же форму,
// к которой Worker приводит POST /watchlist (bare от id из cases.json).
// Любой номер, который видит UI (сырой со скобкой-двойником, апелляционный
// 33-…, кассационный 8Г-…, материал М-…), сводится к канону через карту
// алиасов. До v98 watchlist хранил сырой c.caseNumber, который меняется при
// переходе стадии: звезда «слетала», а канонический id из KV было нечем
// удалить (не отписаться); алиас-дубли в наборе гоняли sync по кругу.
let watchCanonMap = new Map();

function extractParenNumbers(s) {
  const m = String(s || '').match(/\(([^)]+)\)/);
  if (!m) return [];
  return m[1].split(/[;,]/).map(bareCaseNumber).filter(Boolean);
}

function buildWatchCanonMap() {
  const map = new Map();
  const addCase = (c, canonical) => {
    if (!canonical) return;
    const dom = ((c._fi && c._fi.court_domain) || '').trim();
    const candidates = [
      c.rawId, c.caseNumber, c.fiCaseNumber, c.materialNumber,
      c.appealCaseNumber, c.cassationCaseNumber,
      ...extractParenNumbers(c.rawId),
    ];
    for (const raw of candidates) {
      const bare = bareCaseNumber(raw);
      if (!bare) continue;
      if (!map.has(bare)) map.set(bare, canonical);
      // Композитный алиас «домен|номер»: звёзды трека «Иски банка» хранятся
      // в этой форме. Для основного дела запись даёт миграцию composite-звезды
      // при переезде bank-дела в cases.json (звезда «оживает» на переехавшем).
      if (dom && !map.has(dom + '|' + bare)) map.set(dom + '|' + bare, canonical);
    }
  };
  // Присоединённые к другим делам — ПЕРВЫМИ. Записи карты защищены гардом
  // `!map.has(...)`, а общий цикл bank-дел ниже зарегистрирует composite
  // присоединённого дела на самого себя — после него алиас на приёмника молча
  // не встал бы, и звезда осталась бы на деле, которого больше нет.
  // Приёмник может лежать в любой из картотек: bank-дело переезжает в
  // cases.json, как только по нему подана апелляция.
  const bankList = Array.isArray(bankCases) ? bankCases : [];
  const mainList = Array.isArray(allCases) ? allCases : [];
  for (const c of bankList) {
    const fi = c._fi || {};
    if (!fi.merged_into) continue;
    const dom = (fi.court_domain || '').trim();
    const bare = bareCaseNumber(c.rawId || c.caseNumber);
    if (!dom || !bare) continue;
    const targetBare = bareCaseNumber(fi.merged_into);
    const targetDom = (fi.merged_into_domain || dom).trim();
    if (!targetBare) continue;
    const inMain = mainList.some(
      (x) => bareCaseNumber(x.rawId || x.caseNumber) === targetBare
    );
    const canonical = inMain ? targetBare : targetDom + '|' + targetBare;
    map.set(dom + '|' + bare, canonical);
  }
  // Основная картотека первой — при коллизии номеров между судами голый
  // (bare) алиас резолвится в основное дело, bank-дела различает composite.
  for (const c of mainList) {
    addCase(c, bareCaseNumber(c.rawId || c.caseNumber));
  }
  // Bank-дела: канон = composite «домен|номер» (номера не уникальны между
  // судами, bare-канон сталкивал бы два дела в одну звезду).
  for (const c of bankList) {
    const dom = ((c._fi && c._fi.court_domain) || '').trim();
    const bare = bareCaseNumber(c.rawId || c.caseNumber);
    if (!bare) continue;
    addCase(c, dom ? dom + '|' + bare : bare);
  }
  watchCanonMap = map;
}

// Канонический bare-id для любого известного номера дела. Незнакомый номер
// (архивное дело, руками добавленный) — просто bare-форма: не теряем.
// Composite-форма («домен|номер») либо резолвится картой (переехавшее
// bank-дело → bare-канон основного), либо остаётся composite как есть.
function canonCaseNumber(num) {
  const bare = bareCaseNumber(num);
  return watchCanonMap.get(bare) || bare;
}

// Канон конкретного дела: у bank-дел это composite «домен|номер» (безопасно
// при совпадении номеров между судами), у основных — прежний bare-канон.
function caseCanonId(c) {
  if (c && c._bankTrack) {
    const dom = ((c._fi && c._fi.court_domain) || '').trim();
    const bare = bareCaseNumber(c.rawId || c.caseNumber);
    const comp = dom ? dom + '|' + bare : bare;
    return watchCanonMap.get(comp) || comp;
  }
  return canonCaseNumber(c && c.caseNumber);
}

function isWatchedCase(c) {
  return watchlist.has(caseCanonId(c));
}

// Приводит watchlist к канону по свежей карте алиасов. Вызывается после
// каждой загрузки данных: подхватывает legacy-формы из localStorage и смену
// номера дела между прогонами (М-XXXX → 2-XXXX, переход стадии, присоединение
// к другому делу).
let watchlistCanonSynced = false;
function canonicalizeWatchlistSet() {
  if (watchlist.size === 0) return;
  const next = new Set([...watchlist].map(canonCaseNumber));
  const same = next.size === watchlist.size && [...next].every((x) => watchlist.has(x));
  if (same) return;
  watchlist = next;
  try { localStorage.setItem(WATCHLIST_KEY, JSON.stringify([...watchlist])); } catch (_) {}
  // Один POST за загрузку страницы — и только когда набор реально изменился.
  // Сервер канонизирует своей картой, а она строится из cases.json, где
  // bank-дел нет: переезд звезды с присоединённого дела на приёмника знает
  // только фронт, и без этой отправки KV (а значит и push) остался бы на
  // номере, которого больше нет. Флаг обязателен: безусловный sync отсюда
  // давал вечный цикл POST каждые ~600 мс (затирка ответом → ре-экспанд
  // алиасов → новый sync — баг до v98).
  if (!watchlistCanonSynced) {
    watchlistCanonSynced = true;
    scheduleWatchlistSync();
  }
}

function isWatched(caseNumber) {
  // Composite-форма («домен|номер», звёзды bank-дел) проверяется как есть —
  // прогон через bare-канонизацию сломал бы её при коллизии номеров.
  const s = String(caseNumber || '');
  if (s.includes('|')) return watchlist.has(watchCanonMap.get(s) || s);
  return watchlist.has(canonCaseNumber(caseNumber));
}

function watchBtnHtml(cOrNumber) {
  // Принимает объект дела (предпочтительно: у bank-дел канон — composite
  // «домен|номер») либо строку номера (legacy-вызовы).
  const id = (cOrNumber && typeof cOrNumber === 'object')
    ? caseCanonId(cOrNumber)
    : canonCaseNumber(cOrNumber);
  const on = isWatched(id);
  const num = String(id).replace(/'/g, '&#39;');
  return `<button class="watch-btn${on ? ' on' : ''}" `
    + `title="${on ? 'Не отслеживать это дело' : 'Отслеживать это дело — push только по нему'}" `
    + `aria-label="${on ? 'Снять отслеживание' : 'Отслеживать дело'}" `
    + `aria-pressed="${on ? 'true' : 'false'}" `
    + `onclick="event.stopPropagation();toggleWatch('${num}',this)">`
    + (on ? '★' : '☆')
    + `</button>`;
}

function toggleWatch(caseNumber, btn) {
  // Работаем с каноном: у одного дела на странице сосуществуют разные формы
  // номера (сырой со скобкой, 33-…, 8Г-…) — звезда одна на всех, и снятие
  // удаляет именно ту запись, по которой Worker шлёт push. Composite-форма
  // (bank-дела) уже канонична — не прогоняем через bare-карту.
  const s = String(caseNumber || '');
  const canon = s.includes('|') ? (watchCanonMap.get(s) || s) : canonCaseNumber(s);
  if (watchlist.has(canon)) {
    watchlist.delete(canon);
    profileSessionOps.set(canon, 'del');
  } else {
    watchlist.add(canon);
    profileSessionOps.set(canon, 'add');
  }
  _saveProfileOps();
  // Пометка «есть недопушенные правки» — для профильного пути (409-merge и
  // допуш после перезагрузки); без связки с профилем безвредна.
  markProfileDirty();
  try {
    localStorage.setItem(WATCHLIST_KEY, JSON.stringify([...watchlist]));
  } catch (_) {}
  // Если снята последняя звезда внутри «Моих», остаёмся в разделе и
  // показываем его empty-state. Верхний сегмент «Мои» остаётся доступен,
  // а нижний быстрый ярлык рядом с поиском при нуле скрывается.
  // Авто-включение «Моих» при постановке звезды по-прежнему не делаем.
  if (typeof applyFilters === 'function') {
    try { applyFilters(); } catch (_) {}
  } else if (typeof renderChipBar === 'function') {
    try { renderChipBar(); } catch (_) {}
  }
  // Обновляем только нажатую кнопку: перерисовка карточки/строки порождает
  // дёрганье и сбрасывает фокус.
  if (btn) {
    const on = isWatched(caseNumber);
    btn.classList.toggle('on', on);
    btn.textContent = on ? '★' : '☆';
    btn.setAttribute('aria-pressed', on ? 'true' : 'false');
    btn.setAttribute('title', on
      ? 'Не отслеживать это дело'
      : 'Отслеживать это дело — push только по нему');
    btn.setAttribute('aria-label', on ? 'Снять отслеживание' : 'Отслеживать дело');
  }
  // Все остальные копии этой же звёздочки (карточка + строка таблицы +
  // drawer-шапка могут сосуществовать; все передают один и тот же сырой
  // caseNumber) — обновляем синхронно по селектору.
  document.querySelectorAll(
    `.watch-btn[onclick*="toggleWatch('${String(caseNumber).replace(/'/g, "\\'")}'"]`
  ).forEach((el) => {
    if (el === btn) return;
    const on = isWatched(caseNumber);
    el.classList.toggle('on', on);
    el.textContent = on ? '★' : '☆';
    el.setAttribute('aria-pressed', on ? 'true' : 'false');
  });
  // Тоггл «Общий ⇄ Мой» в шапке дайджеста: появляется при первой звезде,
  // прячется при снятии последней; в режиме «Мой» пересобирает тело по
  // новому составу watchlist.
  if (typeof refreshDigestModeVisibility === 'function') {
    try { refreshDigestModeVisibility(); } catch (_) {}
  }
  // В mine-режиме блок «Ближайшие заседания» тоже фильтруется по watchlist
  // — пересоберём при изменении состава звёзд.
  if (filterMineActive && typeof renderAnalytics === 'function') {
    try { renderAnalytics(); } catch (_) {}
  }
  scheduleWatchlistSync();
}
window.toggleWatch = toggleWatch;

function toggleWatchFromDrawer(btn, caseNumber) {
  toggleWatch(caseNumber);
  const on = isWatched(caseNumber);
  btn.classList.toggle('on', on);
  const star = btn.querySelector('.btn-watch-star');
  const label = btn.querySelector('.btn-watch-label');
  if (star) star.textContent = on ? '★' : '☆';
  if (label) label.textContent = on ? 'Не отслеживать' : 'Отслеживать';
}
window.toggleWatchFromDrawer = toggleWatchFromDrawer;

function scheduleWatchlistSync() {
  // Дебаунс 600 мс: серия кликов «отметить 5 дел подряд» = один POST.
  if (watchlistSyncTimer) clearTimeout(watchlistSyncTimer);
  watchlistSyncTimer = setTimeout(syncWatchlistToWorker, 600);
}

// Диспетчер синка: связанное устройство идёт профильным путём, остальные —
// прежним (запись на push-подписку). Дебаунс общий (scheduleWatchlistSync).
async function syncWatchlistToWorker() {
  watchlistSyncTimer = null;
  if (!PUSH_WORKER_URL) return; // push у территории отключён (нет Worker'а)
  const pid = getProfileId();
  if (pid) return syncWatchlistToProfile(pid);
  return syncWatchlistToWorkerLegacy();
}

async function syncWatchlistToWorkerLegacy() {
  if (!('serviceWorker' in navigator) || !('PushManager' in window)) return;
  try {
    const reg = await navigator.serviceWorker.ready;
    const sub = await reg.pushManager.getSubscription();
    if (!sub) return; // нет подписки — синхронизировать некуда
    const r = await workerFetch('/watchlist', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ endpoint: sub.endpoint, watchlist: [...watchlist] }),
    });
    if (!r.ok) return;
    // Worker канонизирует номера по своему свежему cases.json. Локальный
    // набор уже канонический (см. canonCaseNumber), поэтому обычно ответ
    // совпадает и мы выходим. Расхождение возможно, если данные Worker'а
    // новее наших (номер дела сменился между прогонами) — принимаем
    // серверную версию. Новый sync отсюда НЕ планируем: до v98 связка
    // «затирка ответом → ре-экспанд алиасов → новый sync» крутила
    // POST /watchlist бесконечно.
    let data = null;
    try { data = await r.json(); } catch (_) {}
    if (getProfileId() || !data || !Array.isArray(data.canonical)) return;
    const local = [...watchlist].sort().join('|');
    const server = [...data.canonical].map(canonCaseNumber).sort().join('|');
    if (local === server) return;
    watchlist = new Set([...data.canonical].map(canonCaseNumber));
    try {
      localStorage.setItem(WATCHLIST_KEY, JSON.stringify([...watchlist]));
    } catch (_) {}
    if (typeof applyFilters === 'function') {
      try { applyFilters(); } catch (_) {}
    } else if (typeof renderTable === 'function') {
      try { renderTable(); renderMobileCards(); } catch (_) {}
    }
  } catch (e) {
    console.warn('watchlist sync failed:', e);
  }
}

// ── Профильный путь синка ──────────────────────────────────────────────────

// Единый приём СЕРВЕРНОГО набора: канонизация, запись, перерисовки.
// ⚠️ scheduleWatchlistSync отсюда НЕ зовётся — анти-цикл v98 («затирка
// ответом → новый sync» крутила POST бесконечно).
function _adoptServerWatchlist(arr) {
  // Не-массив (отсутствующее/переименованное поле ответа) — ИГНОРИРУЕМ, а не
  // принимаем как пустой набор: прежний `? arr : []` при любом расхождении
  // версий фронт/Worker молча обнулял все звёзды устройства.
  if (!Array.isArray(arr)) return;
  watchlist = new Set(arr.map(canonCaseNumber).filter(Boolean));
  try {
    localStorage.setItem(WATCHLIST_KEY, JSON.stringify([...watchlist]));
  } catch (_) {}
  if (typeof applyFilters === 'function') {
    try { applyFilters(); } catch (_) {}
  } else if (typeof renderTable === 'function') {
    try { renderTable(); renderMobileCards(); } catch (_) {}
  }
  if (typeof refreshDigestModeVisibility === 'function') {
    try { refreshDigestModeVisibility(); } catch (_) {}
  }
  if (filterMineActive && typeof renderAnalytics === 'function') {
    try { renderAnalytics(); } catch (_) {}
  }
}

// Накат тоглов текущей сессии поверх серверного набора: закрывает 409-merge
// и гонку «сервер ответил, пока юрист кликал звёзды».
function _applySessionOps(serverArr) {
  const out = new Set(
    (Array.isArray(serverArr) ? serverArr : []).map(canonCaseNumber).filter(Boolean)
  );
  for (const [canon, op] of profileSessionOps) {
    if (op === 'add') out.add(canon); else out.delete(canon);
  }
  return [...out];
}

// Свежее профильное состояние (из /profile/get или ответа /subscribe).
// Сервер новее → принимаем целиком (полное зеркало, включая снятые на другом
// устройстве звёзды), поверх — тоглы текущей сессии, если успели кликнуть.
// Не новее, но есть недопушенные правки → допушим их.
function applyProfileServerState(list, updatedAt) {
  const ts = Number(updatedAt) || 0;
  if (ts > getProfileBaseTs()) {
    try { rememberMoveStars(getProfileId(), watchlist, list); } catch (_) {}
    _adoptServerWatchlist(_applySessionOps(list));
    setProfileBaseTs(ts);
    if (profileSessionOps.size) {
      markProfileDirty();
      scheduleWatchlistSync();
    } else {
      clearProfileDirty();
    }
  } else if (isProfileDirty()) {
    scheduleWatchlistSync();
  }
}

// Запись профильного набора. ЕДИНСТВЕННЫЙ гард — PUSH_WORKER_URL: профиль не
// зависит от push-подписки, устройство с запрещёнными уведомлениями тоже
// синхронизируется (решение юриста; страж test_profile_sync_has_no_push_guards).
async function syncWatchlistToProfile(profileId, isRetry) {
  if (!PUSH_WORKER_URL) return;
  // Снимок тоглов, вошедших в ЭТОТ POST: ответ летит сотни мс, и звезда,
  // поставленная за это время, не должна ни потеряться при приёме серверного
  // набора, ни посчитаться подтверждённой (разбор 26.08.2026 — прежний
  // безусловный сброс буфера до сравнения стирал её и локально, и следующим
  // отложенным синком в KV; страж test_success_branch_keeps_inflight_ops).
  const sentOps = new Map(profileSessionOps);
  try {
    const r = await workerFetch('/profile/watchlist', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        profile_id: profileId,
        watchlist: [...watchlist],
        base_ts: getProfileBaseTs(),
      }),
    });
    let data = null;
    try { data = await r.json(); } catch (_) {}
    if (r.status === 409 && data && data.error === 'conflict') {
      // Набор менялся с другого устройства после нашего base_ts. Накатываем
      // тоглы своей сессии поверх серверного и повторяем РОВНО один раз.
      _adoptServerWatchlist(_applySessionOps(data.canonical));
      setProfileBaseTs(Number(data.updated_at) || 0);
      if (!isRetry && profileSessionOps.size) {
        return syncWatchlistToProfile(profileId, true);
      }
      // Повторный конфликт: сервер принят (строкой выше), но свои тоглы НЕ
      // выбрасываем — прежний clear() оставлял их в локальном наборе
      // «фантомом», который стирала первая же чужая запись. dirty остаётся,
      // их допушит следующий sync (тогл юриста или загрузка страницы) —
      // немедленный повтор не планируем, чтобы не устроить шторм при
      // одновременных правках с двух устройств.
      if (profileSessionOps.size) markProfileDirty(); else clearProfileDirty();
      return;
    }
    if (r.status === 404 && data && data.error === 'profile_not_found') {
      // Профиль удалён на сервере — тихо расцепляемся (паттерн markAsOwner
      // при 401) и уходим на легаси-путь. Голый 404 без JSON (старый Worker
      // без /profile/*) сюда не попадает — он ниже, в ветке «молчим».
      clearProfileLink();
      showToast('Синхронизация подписок отключена: профиль не найден на сервере', { type: 'info' });
      syncWatchlistToWorkerLegacy();
      return;
    }
    if (!r.ok || !data || !Array.isArray(data.canonical)) {
      _notifySyncFailOnce(); // сеть/500 — dirty остаётся
      return;
    }
    setProfileBaseTs(Number(data.updated_at) || 0);
    // Подтверждены только тоглы, вошедшие в отправленный набор; кликнутое
    // во время полёта POST остаётся в буфере и уходит следующим синком.
    for (const [canon, op] of sentOps) {
      if (profileSessionOps.get(canon) === op) profileSessionOps.delete(canon);
    }
    _saveProfileOps();
    if (profileSessionOps.size) {
      markProfileDirty();
      scheduleWatchlistSync(); // каждый заход съедает свой снимок — конечно
    } else {
      clearProfileDirty();
    }
    // Канонизация Worker'а могла схлопнуть алиасы — принимаем расхождение
    // БЕЗ немедленного re-sync того же набора (анти-цикл v98 из легаси-пути);
    // серверный набор берём с накатом оставшихся тоглов, не поверх них.
    const merged = _applySessionOps(data.canonical);
    const local = [...watchlist].sort().join('|');
    const server = [...merged].sort().join('|');
    if (local !== server) _adoptServerWatchlist(merged);
  } catch (e) {
    console.warn('profile watchlist sync failed:', e); // dirty остаётся — допушится
    _notifySyncFailOnce();
  }
}

// Фоновый провал синка перестал быть немым (разбор блокировок 27.08.2026):
// один тост на сессию, дальше о недопушенном говорят точка на 🔗 и строка в
// шторке. Каждый провал тостить нельзя — при лежащем Worker'е их серия.
let _syncFailToastShown = false;
function _notifySyncFailOnce() {
  if (_syncFailToastShown) return;
  _syncFailToastShown = true;
  showToast('Подписки (★) пока не отправлены: сервер недоступен. Изменения '
    + 'сохранены на устройстве и уйдут сами при появлении связи', { type: 'info', duration: 6000 });
}

// Загрузка профильного набора при старте страницы (fire-and-forget).
// Голый 404 (старый Worker без /profile/*) и сеть — молчим: устройство живёт
// локальным набором, связка не рвётся.
async function loadProfileWatchlist() {
  const pid = getProfileId();
  if (!pid || !PUSH_WORKER_URL) return;
  try {
    const r = await workerFetch('/profile/get', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ profile_id: pid }),
    });
    let data = null;
    try { data = await r.json(); } catch (_) {}
    if (r.status === 404 && data && data.error === 'profile_not_found') {
      clearProfileLink();
      showToast('Синхронизация подписок отключена: профиль не найден на сервере', { type: 'info' });
      return;
    }
    if (!r.ok || !data) return;
    applyProfileServerState(data.watchlist, data.updated_at);
  } catch (_) { /* офлайн — живём локальным набором */ }
}

// ── Шторка «Синхронизация подписок» (связывание устройств) ────────────────────

let _syncCodeShown = null; // код связывания, показанный в шторке этого сеанса

// Endpoint push-подписки устройства, если она есть. Best-effort: без push
// связку хранит только localStorage — Worker привяжет подписку позже, когда
// /subscribe принесёт profile_id.
async function currentPushEndpoint() {
  try {
    if (!('serviceWorker' in navigator) || !('PushManager' in window)) return '';
    const reg = await navigator.serviceWorker.ready;
    const sub = await reg.pushManager.getSubscription();
    return sub ? sub.endpoint : '';
  } catch (_) { return ''; }
}

function openSyncSheet() {
  const sheet = document.getElementById('sync-sheet');
  const scrim = document.getElementById('sync-scrim');
  if (!sheet) return;
  renderSyncSheet();
  sheet.classList.add('open');
  sheet.setAttribute('aria-hidden', 'false');
  if (scrim) scrim.classList.add('open');
}
window.openSyncSheet = openSyncSheet;

function closeSyncSheet() {
  const sheet = document.getElementById('sync-sheet');
  const scrim = document.getElementById('sync-scrim');
  if (!sheet) return;
  stopSyncScan(); // камера не должна пережить закрытие окна
  sheet.classList.remove('open');
  sheet.setAttribute('aria-hidden', 'true');
  if (scrim) scrim.classList.remove('open');
  _syncCodeShown = null; // повторное открытие — свежее состояние, не старый код
  applyPendingDataRefresh();
}
window.closeSyncSheet = closeSyncSheet;

// ── Шторка «Настройки» (⚙ в шапке, 03.09.2026) ─────────────────────────
// Сюда переехали вещи «настроил один раз»: push-уведомления (раньше
// колокольчик в шапке), синхронизация устройств (кнопка 🔗), календарный
// фид (жил внутри шторки синка) и «Обновить данные» (кнопка шапки; данные
// теперь перечитываются сами при возврате во вкладку — см.
// AUTO_REFRESH_MIN_MS). В шапке остались ⚙ и тема. Форма — та же шторка,
// что у синка (bottom-sheet на телефоне, мини-окно по центру на десктопе —
// общее CSS-переопределение #sync-sheet/#whatsnew-sheet/#settings-sheet).
// Вёрстка — список строк в духе системных настроек (разбор юриста
// 03.09.2026: первая версия была «стеной текста»): строка = значок,
// название, короткий статус, шеврон; тап раскрывает ОДИН раздел с одной
// главной кнопкой, пояснения — в свёртке «Как это работает». Значки —
// inline-SVG на currentColor, эмодзи в кнопках нет (выпадают из палитры
// темы). Рендер конкатенацией строк, без template literal.
let _pushUi = { state: 'none', onReadyClick: null };
let _settingsOpenSection = null; // id раскрытого раздела (один за раз)

const ST_ICONS = {
  bell: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M18 8a6 6 0 0 0-12 0c0 7-3 9-3 9h18s-3-2-3-9"/><path d="M13.73 21a2 2 0 0 1-3.46 0"/></svg>',
  link: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M10 13a5 5 0 0 0 7.54.54l3-3a5 5 0 0 0-7.07-7.07l-1.72 1.71"/><path d="M14 11a5 5 0 0 0-7.54-.54l-3 3a5 5 0 0 0 7.07 7.07l1.71-1.71"/></svg>',
  calendar: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><rect x="3" y="4" width="18" height="18" rx="2"/><path d="M16 2v4M8 2v4M3 10h18"/></svg>',
  refresh: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><polyline points="23 4 23 10 17 10"/><polyline points="1 20 1 14 7 14"/><path d="M3.51 9a9 9 0 0114.85-3.36L23 10M1 14l4.64 4.36A9 9 0 0020.49 15"/></svg>',
  info: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><circle cx="12" cy="12" r="10"/><path d="M12 16v-4M12 8h.01"/></svg>',
  chevron: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><polyline points="6 9 12 15 18 9"/></svg>',
};

function openSettingsSheet() {
  const sheet = document.getElementById('settings-sheet');
  const scrim = document.getElementById('settings-scrim');
  if (!sheet) return;
  renderSettingsSheet();
  sheet.classList.add('open');
  sheet.setAttribute('aria-hidden', 'false');
  if (scrim) scrim.classList.add('open');
  // Тело шторки переживает закрытие вместе со своим scrollTop — открываем
  // всегда с первого раздела. ⚠️ Сброс ПОСЛЕ .open: у закрытой шторки
  // присвоение scrollTop не держится (проверено 03.09.2026).
  const body = document.getElementById('settings-sheet-body');
  if (body) body.scrollTop = 0;
}
window.openSettingsSheet = openSettingsSheet;

function closeSettingsSheet() {
  const sheet = document.getElementById('settings-sheet');
  const scrim = document.getElementById('settings-scrim');
  if (!sheet) return;
  sheet.classList.remove('open');
  sheet.setAttribute('aria-hidden', 'true');
  if (scrim) scrim.classList.remove('open');
  _settingsOpenSection = null; // повторное открытие — свёрнутый список
  applyPendingDataRefresh();
}
window.closeSettingsSheet = closeSettingsSheet;

// Раскрыть/свернуть раздел (один за раз — «аккордеон»).
function settingsToggle(id) {
  _settingsOpenSection = (_settingsOpenSection === id) ? null : id;
  renderSettingsSheet();
}
window.settingsToggle = settingsToggle;

// «Открыть» в разделе синхронизации: шторка поверх шторки не нужна —
// закрываем настройки и открываем прежнюю шторку синка (коды, QR, сканер).
function settingsOpenSync() {
  closeSettingsSheet();
  openSyncSheet();
}
window.settingsOpenSync = settingsOpenSync;

// Ручное обновление картотеки и дайджеста без ожидания следующего входа.
function settingsRefreshData() {
  closeSettingsSheet();
  refreshData();
}
window.settingsRefreshData = settingsRefreshData;

// Строка списка: значок · название · статус · шеврон; раскрытый раздел
// получает панель под строкой. opts.action — строка-действие без панели.
function settingsRowHtml(id, icon, title, status, statusCls, panelHtml, opts) {
  const direct = !!(opts && opts.action);
  const open = !direct && _settingsOpenSection === id;
  return '<div class="st-item' + (open ? ' is-open' : '') + '" id="st-item-' + id + '">'
    + '<button type="button" class="st-row" '
    + (direct
      ? 'onclick="' + opts.action + '"'
      : 'onclick="settingsToggle(\'' + id + '\')" aria-expanded="' + (open ? 'true' : 'false') + '"')
    + '>'
    + '<span class="st-row-icon">' + (ST_ICONS[icon] || '') + '</span>'
    + '<span class="st-row-main"><span class="st-row-title">' + title + '</span>'
    + '<span class="st-row-status' + (statusCls ? ' ' + statusCls : '') + '">' + status + '</span></span>'
    + (direct ? '' : '<span class="st-row-chev">' + ST_ICONS.chevron + '</span>')
    + '</button>'
    + (open ? '<div class="st-panel">' + panelHtml + '</div>' : '')
    + '</div>';
}

function settingsFoldHtml(text) {
  return '<details class="st-fold"><summary>Как это работает</summary>'
    + '<div class="st-note">' + text + '</div></details>';
}

// Раздел «Уведомления»: статус словами + действие (см. setPushUiState).
function settingsPushSectionHtml() {
  const st = _pushUi.state;
  let status = 'Недоступны в этом браузере', cls = '', panel = '';
  const how = settingsFoldHtml('Пуш о новых делах и о событиях по делам со ★ приходит на это '
    + 'устройство сразу после утреннего прогона. Разрешение общее на сайт, включается только '
    + 'по вашему нажатию.');
  if (st === 'on') {
    status = 'Включены'; cls = 'is-on';
    panel = '<div class="st-note">Приходят на это устройство. Отключить — запретить уведомления '
      + 'для сайта в настройках браузера (или удалить приложение).</div>' + how;
  } else if (st === 'retry') {
    status = 'Нет подтверждения';
    panel = '<button class="st-btn" onclick="settingsPushEnable()">Проверить ещё раз</button>' + how;
  } else if (st === 'ready') {
    status = 'Выключены';
    panel = '<button class="st-btn st-btn-primary" id="st-push-btn" onclick="settingsPushEnable()">Включить уведомления</button>' + how;
  } else if (st === 'ios-install') {
    status = 'Только из установленного приложения'; cls = 'is-warn';
    panel = '<div class="st-note">На iPhone уведомления работают из приложения на экране «Домой»: '
      + 'Поделиться → «На экран “Домой”», затем открыть с иконки и включить их здесь.</div>';
  } else if (st === 'denied') {
    status = 'Запрещены в браузере'; cls = 'is-warn';
    panel = '<div class="st-note">Разрешите уведомления для сайта в настройках браузера и '
      + 'обновите страницу.</div>';
  } else {
    panel = '<div class="st-note">Этот браузер не поддерживает push-уведомления или у территории '
      + 'нет сервера уведомлений.</div>';
  }
  return settingsRowHtml('push', 'bell', 'Уведомления', status, cls, panel);
}

// Раздел «Синхронизация устройств»: статус + переход в шторку синка.
function settingsSyncSectionHtml() {
  const pid = getProfileId();
  const dirty = !!pid && isProfileDirty();
  const status = pid
    ? ('Связано · профиль ' + escHtml(pid.slice(0, 8)) + (dirty ? ' · есть неотправленные ★' : ''))
    : 'Не связано';
  let panel = '';
  if (dirty) {
    panel += '<div class="sync-status-pending">⏳ Есть неотправленные изменения ★ — '
      + 'уйдут сами при появлении связи с сервером</div>';
  }
  panel += '<div class="st-note">' + (pid
    ? 'Подписки на дела (★, сейчас: ' + watchlist.size + ') общие для всех связанных устройств.'
    : 'Свяжите телефон и компьютер — подписки на дела (★) станут общими. Push не обязателен.')
    + '</div>'
    + '<button class="st-btn' + (pid ? '' : ' st-btn-primary') + '" onclick="settingsOpenSync()">'
    + (pid ? 'Подключить ещё / отвязать' : 'Связать устройства') + '</button>'
    + settingsFoldHtml('Устройства связываются шестизначным кодом или QR (10 минут, один раз). '
      + 'После связки постановка и снятие ★ зеркалятся на всех устройствах территории; '
      + 'календарная ссылка общая.');
  return settingsRowHtml('sync', 'link', 'Синхронизация устройств', status,
    dirty ? 'is-warn' : (pid ? 'is-on' : ''), panel);
}

function settingsCalendarSectionHtml() {
  const token = getCalFeedToken();
  return settingsRowHtml('calendar', 'calendar', 'Календарь заседаний',
    token ? 'Подключён' : 'Не подключён', token ? 'is-on' : '', calFeedBlockHtml());
}

// Строка-действие «Обновить данные»: статус — штамп данных, как в шапке.
function settingsRefreshRowHtml() {
  let status = 'Перечитать с сервера';
  try {
    const stamp = currentDataStamp();
    if (stamp) {
      status = 'Данные от ' + stamp.toLocaleString('ru-RU',
        { day: '2-digit', month: '2-digit', hour: '2-digit', minute: '2-digit' });
    }
  } catch (_) {}
  return settingsRowHtml('refresh', 'refresh', 'Обновить данные', status, '', '',
    { action: 'settingsRefreshData()' });
}

// Раздел «О приложении»: версия сборки (из ?v= у app.js), территория,
// повторный показ анонса.
function settingsAboutSectionHtml() {
  let ver = '';
  try {
    const sc = document.querySelector('script[src*="app.js?v="]');
    const m = sc && /[?&]v=([^&]+)/.exec(sc.getAttribute('src') || '');
    if (m) ver = m[1];
  } catch (_) {}
  const regionEl = document.getElementById('header-region');
  const region = regionEl ? regionEl.textContent : '';
  const status = 'СберСуд' + (region ? ' · ' + escHtml(region) : '') + (ver ? ' · версия ' + escHtml(ver) : '');
  const panel = '<div class="st-note">Данные обновляются сами при возврате на страницу; '
    + 'дайджест и пуш — после утреннего прогона.</div>'
    + '<button class="st-btn" onclick="showWhatsNewAgain()">Показать «Что нового»</button>';
  return settingsRowHtml('about', 'info', 'О приложении', status, '', panel);
}

function renderSettingsSheet() {
  const body = document.getElementById('settings-sheet-body');
  if (!body) return;
  body.innerHTML = '<div class="st-list">'
    + settingsPushSectionHtml()
    + settingsSyncSectionHtml()
    + settingsCalendarSectionHtml()
    + settingsRefreshRowHtml()
    + (moveSite ? settingsRowHtml('move', 'info', 'Как перейти на delosud.ru', moveSite.url.slice(8), '', '', {action:'reopenMoveNotice()'}) : '')
    + settingsAboutSectionHtml()
    + '</div>';
}

function fmtPairCode(code) {
  // Код цифровой, 6 знаков — показываем группами: «123-456». Дефис только
  // для чтения, на цифровой клавиатуре его добавляет само поле.
  const c = String(code || '');
  return c.length > 3 ? c.slice(0, 3) + '-' + c.slice(3) : c;
}

function formatPairCodeInput(event) {
  const input = event.target;
  const raw = input.value;
  const digits = raw.replace(/\D/g, '').slice(0, 6);
  const formatted = fmtPairCode(digits);
  if (formatted === raw) return;
  const before = raw.slice(0, input.selectionStart ?? raw.length).replace(/\D/g, '').length;
  // Только что удалённый разделитель восстановится. Оставляем курсор со
  // стороны удаления, чтобы Backspace и Delete могли добраться до цифры.
  const beyondDash = before > 3 || (before === 3 && event.inputType === 'deleteContentForward');
  const caret = Math.min(formatted.length, before + (beyondDash ? 1 : 0));
  input.value = formatted;
  input.setSelectionRange(caret, caret);
}

// Блок «Календарь заседаний» внутри модалки синка: единый для связанных и
// несвязанных устройств. ОДНА умная кнопка (subscribeCalendar): токен
// добывается сам, календарь открывается сразу — 1 тап + системное
// Панель раздела «Календарь заседаний» шторки настроек (03.09.2026).
// Главная кнопка зависит от УСТРОЙСТВА: телефон → «Добавить в календарь»
// (subscribeCalendar: подписка по ссылке, обновляется сама); компьютер →
// «Скачать файл (.ics)» — в банке рабочие станции Linux с веб-OWA, где
// «Добавить календарь → Из Интернета» исполняет сервер Exchange без выхода
// в интернет (проверка 03.09.2026: не открыл даже публичный ICS Google),
// единственный путь туда — импорт «Из файла» (снимок без обновлений).
// Кнопка «Outlook» (outlook.live.com — личные ящики Microsoft) удалена: в
// банке она не открывалась и вводила в заблуждение. Пояснения — в свёртке
// «Как это работает», чтобы панель читалась за секунду.
const CAL_SUBSCRIBE_LABEL = 'Добавить в календарь';
function calIsMobileDevice() {
  const ua = navigator.userAgent || '';
  return /iPhone|iPad|iPod|Android/i.test(ua)
    || (ua.indexOf('Macintosh') !== -1 && 'ontouchend' in document);
}
function calFeedBlockHtml() {
  const token = getCalFeedToken();
  const mobile = calIsMobileDevice();
  let html = '';
  if (mobile) {
    html += '<div class="st-note">Заседания дел со ★ появятся в календаре телефона и будут '
      + 'обновляться сами (с задержкой до суток; срочное — пуш и дашборд).</div>'
      + '<button class="st-btn st-btn-primary" id="cal-subscribe-btn" '
      + 'onclick="subscribeCalendar()">' + CAL_SUBSCRIBE_LABEL + '</button>';
  } else {
    html += '<div class="st-note">Для рабочего компьютера: скачайте файл и загрузите его в OWA '
      + '(Календарь → Добавить календарь → Из файла). Это снимок на момент загрузки, '
      + 'обновляться он не будет — при переносах повторите.</div>'
      + '<button class="st-btn st-btn-primary" onclick="downloadCalFeed()">Скачать файл (.ics)</button>';
  }
  html += '<div class="st-btn-row">'
    + (mobile
      ? '<button class="st-btn" onclick="downloadCalFeed()">Скачать файл (.ics)</button>'
      : '<button class="st-btn" id="cal-subscribe-btn" onclick="subscribeCalendar()">' + CAL_SUBSCRIBE_LABEL + '</button>')
    + '<button class="st-btn" onclick="copyCalFeedUrl()">Скопировать ссылку</button>'
    + (token
      ? '<button class="st-btn st-btn-danger" onclick="regenerateCalFeed()">Перевыпустить ссылку</button>'
      : '')
    + '</div>'
    + '<details class="st-fold"><summary>Как это работает</summary>'
    + '<div class="st-note">Телефон: подписка по ссылке — календарь сам перечитывает расписание, '
    + 'переносы обновляются, отпавшие дела исчезают. Корпоративный OWA: подписка по ссылке не '
    + 'работает (почтовый сервер банка не выходит в интернет), поэтому только файл через '
    + '«Добавить календарь → Из файла». «Скопировать ссылку» — для календарей с подпиской по '
    + 'адресу (Google, Thunderbird и т.п.); в OWA ссылку вставлять бесполезно.</div>'
    + (token ? '<div class="sync-feed-url">' + escHtml(calFeedWebcalUrl(token)) + '</div>' : '')
    + '</details>';
  return html;
}

function renderSyncSheet() {
  const body = document.getElementById('sync-sheet-body');
  if (!body) return;
  stopSyncScan(); // пересборка тела убивает <video> — камера глохнет всегда
  const pid = getProfileId();
  let html = '';
  if (_syncCodeShown) {
    html = '<div class="sync-block">'
      + '<div class="sync-note">Введите этот код на втором устройстве (⚙ Настройки → '
      + 'Синхронизация → «Связать»). Код действует 10 минут и работает один раз.</div>'
      + '<div class="sync-code" id="sync-code-display">' + fmtPairCode(_syncCodeShown) + '</div>'
      + '<div class="sync-qr" id="sync-qr"></div>'
      + '<div class="sync-note sync-qr-note">Или наведите камеру телефона на QR — '
      + 'дашборд откроется и свяжет устройство сам.</div>'
      + '<button class="sheet-btn-done sync-btn" onclick="closeSyncSheet()">Готово</button>'
      + '</div>';
  } else if (pid) {
    html = '<div class="sync-block">'
      + '<div class="sync-status-on">✓ Устройство связано</div>'
      + '<div class="sync-quiet">профиль ' + pid.slice(0, 8) + '</div>'
      // Недопушенные правки ★ (Worker недоступен/офлайн) — честно говорим,
      // что звёзды пока локальные; та же причина зажигает точку на ⚙ в шапке.
      + (isProfileDirty()
        ? '<div class="sync-status-pending">⏳ Есть неотправленные изменения ★ — '
          + 'уйдут сами при появлении связи с сервером</div>'
        : '')
      + '<div class="sync-note">Подписки (сейчас: ' + watchlist.size + ') общие для всех '
      + 'связанных устройств территории — и постановка ★, и снятие.</div>'
      + '<button class="sheet-btn-done sync-btn" onclick="requestPairCode()">Подключить ещё устройство</button>'
      + '<button class="sync-btn sync-btn-danger" onclick="unlinkThisDevice()">Отвязать это устройство</button>'
      + '</div>';
  } else {
    html = '<div class="sync-block">'
      + '<div class="sync-note">Подписки на дела (★) станут общими на всех связанных '
      + 'устройствах территории. Push-подписка не обязательна.</div>'
      + '<div class="sync-note">Это первое устройство? Получите код для второго:</div>'
      + '<button class="sheet-btn-done sync-btn" onclick="requestPairCode()">Получить код</button>'
      + '<div class="sync-divider">или</div>'
      + '<div class="sync-note">Введите 6 цифр с первого устройства. Дефис появится сам.</div>'
      + '<div class="sync-code-row">'
      + '<input id="sync-code-input" class="sync-input" type="text" inputmode="numeric" '
      + 'autocomplete="one-time-code" spellcheck="false" placeholder="123-456" '
      + 'oninput="formatPairCodeInput(event)" '
      + 'aria-label="Код связывания">'
      + '<button class="sheet-btn-done sync-btn" id="sync-code-submit" onclick="submitPairCode()">Связать</button>'
      + '</div>'
      + (canScanQr()
        ? '<button class="sync-btn sync-btn-scan" onclick="startSyncScan()">📷 Сканировать QR</button>'
        : '')
      + '</div>';
  }
  body.innerHTML = html;
  if (_syncCodeShown) renderSyncQr(_syncCodeShown);
}

// QR с deep-link'ом «?pair=<код>»: его читает СИСТЕМНАЯ камера любого
// телефона (встроенного сканера в PWA нет намеренно — BarcodeDetector не
// поддержан в iOS Safari, а getUserMedia+библиотека того не стоят). Генератор
// — vendored qrcode-gen.js; если он не загрузился, блок тихо прячется,
// текстовый код остаётся основным путём.
function renderSyncQr(code) {
  const el = document.getElementById('sync-qr');
  if (!el) return;
  if (typeof qrcode !== 'function') { el.style.display = 'none'; return; }
  try {
    const url = location.origin + location.pathname + '?pair=' + encodeURIComponent(code);
    const qr = qrcode(0, 'M'); // 0 = версия по вместимости
    qr.addData(url);
    qr.make();
    el.innerHTML = qr.createSvgTag({ cellSize: 4, margin: 2, scalable: true });
  } catch (e) {
    console.warn('QR связывания не построился:', e);
    el.style.display = 'none';
  }
}

// Deep-link из QR: «?pair=<код>» на втором устройстве вводит код сам.
// Параметр вычищается из URL сразу (паттерн ?owner= — history.replaceState),
// код одноразовый и чужим глазам в адресной строке не нужен.
async function maybeHandlePairParam() {
  let code = '';
  try {
    const params = new URLSearchParams(window.location.search);
    code = (params.get('pair') || '').trim();
    if (code) {
      params.delete('pair');
      const qs = params.toString();
      history.replaceState(null, '', window.location.pathname + (qs ? '?' + qs : '') + window.location.hash);
    }
  } catch (_) {}
  if (!code) return;
  if (getProfileId()) {
    showToast('Устройство уже связано — чтобы сменить профиль, сначала отвяжите его (⚙ Настройки → Синхронизация)', { type: 'error' });
    return;
  }
  openSyncSheet();
  const inp = document.getElementById('sync-code-input');
  if (inp) inp.value = code;
  await submitPairCode();
}

// ── Сканер QR внутри приложения ────────────────────────────────────────────
// Нужен ради PWA на iOS: у приложения «на Домой» хранилище ОТДЕЛЬНОЕ от
// Safari, и deep-link из системной камеры связал бы вкладку Safari, а не
// PWA. getUserMedia в iOS-PWA работает с 14.3; декодер — vendored jsqr.js
// (BarcodeDetector в iOS Safari нет), грузится ЛЕНИВО по нажатию кнопки
// (256 КБ не должны ездить каждому на старте).

let _syncScanStream = null;
let _syncScanTimer = null;

function canScanQr() {
  return !!(navigator.mediaDevices && navigator.mediaDevices.getUserMedia);
}

function stopSyncScan() {
  if (_syncScanTimer) { clearInterval(_syncScanTimer); _syncScanTimer = null; }
  if (_syncScanStream) {
    try { _syncScanStream.getTracks().forEach((t) => t.stop()); } catch (_) {}
    _syncScanStream = null;
  }
}

function loadJsQr() {
  return new Promise((resolve, reject) => {
    if (typeof jsQR === 'function') { resolve(); return; }
    const s = document.createElement('script');
    s.src = 'jsqr.js?v=1';
    s.onload = () => {
      if (typeof jsQR === 'function') resolve();
      else reject(new Error('jsQR не определился'));
    };
    s.onerror = () => reject(new Error('jsqr.js не загрузился'));
    document.head.appendChild(s);
  });
}

// Из распознанного текста достаём код: deep-link «?pair=…» или голые цифры.
function extractPairCode(text) {
  const s = String(text || '');
  const m = s.match(/[?&]pair=([0-9-]+)/i);
  if (m) return m[1].replace(/-/g, '');
  const norm = s.replace(/[\s-]/g, '');
  return /^\d{6,10}$/.test(norm) ? norm : null;
}

function renderSyncScanView() {
  const body = document.getElementById('sync-sheet-body');
  if (!body) return;
  body.innerHTML = '<div class="sync-block">'
    + '<div class="sync-note">Наведите камеру на QR-код на экране первого устройства.</div>'
    + '<video id="sync-scan-video" class="sync-scan-video" muted autoplay playsinline></video>'
    + '<button class="sync-btn sync-btn-danger" onclick="cancelSyncScan()">Отмена</button>'
    + '</div>';
}

function cancelSyncScan() {
  stopSyncScan();
  renderSyncSheet();
}
window.cancelSyncScan = cancelSyncScan;

async function startSyncScan() {
  if (!canScanQr()) return;
  try {
    await loadJsQr();
  } catch (_) {
    showToast('Сканер недоступен: декодер не загрузился — введите код цифрами', { type: 'error' });
    return;
  }
  let stream;
  try {
    stream = await navigator.mediaDevices.getUserMedia({ video: { facingMode: 'environment' } });
  } catch (_) {
    showToast('Камера недоступна или доступ не разрешён — введите код цифрами', { type: 'error' });
    return;
  }
  _syncScanStream = stream;
  renderSyncScanView();
  const video = document.getElementById('sync-scan-video');
  if (!video) { stopSyncScan(); return; }
  video.srcObject = stream;
  try { await video.play(); } catch (_) {}
  const canvas = document.createElement('canvas');
  const ctx = canvas.getContext('2d', { willReadFrequently: true });
  _syncScanTimer = setInterval(() => {
    if (!video.videoWidth || typeof jsQR !== 'function') return;
    canvas.width = video.videoWidth;
    canvas.height = video.videoHeight;
    let found = null;
    try {
      ctx.drawImage(video, 0, 0);
      const img = ctx.getImageData(0, 0, canvas.width, canvas.height);
      const res = jsQR(img.data, img.width, img.height);
      if (res && res.data) found = extractPairCode(res.data);
    } catch (_) {}
    if (found) {
      stopSyncScan();
      renderSyncSheet();
      const inp = document.getElementById('sync-code-input');
      if (inp) inp.value = found;
      submitPairCode();
    }
  }, 250);
}
window.startSyncScan = startSyncScan;

// ── «Что нового» — одноразовый анонс функций ───────────────────────────────
// Показывается ОДИН раз при первом открытии после обновления; маркер —
// id текущего анонса в lsKey('whatsnew_seen') (следующий анонс = новый id,
// механизм переиспользуется). Ставится при ЛЮБОМ закрытии, включая кнопки
// действий и скрим.

const WHATSNEW_KEY = lsKey('whatsnew_seen');
const WHATSNEW_ID = 'settings-2026-09'; // бампать при следующем анонсе

function maybeShowWhatsNew() {
  try {
    if (localStorage.getItem(WHATSNEW_KEY) === WHATSNEW_ID) return;
  } catch (_) { return; }
  const sheet = document.getElementById('whatsnew-sheet');
  const scrim = document.getElementById('whatsnew-scrim');
  if (!sheet) return;
  sheet.classList.add('open');
  sheet.setAttribute('aria-hidden', 'false');
  if (scrim) scrim.classList.add('open');
}

function closeWhatsNew() {
  try { localStorage.setItem(WHATSNEW_KEY, WHATSNEW_ID); } catch (_) {}
  const sheet = document.getElementById('whatsnew-sheet');
  const scrim = document.getElementById('whatsnew-scrim');
  if (!sheet) return;
  sheet.classList.remove('open');
  sheet.setAttribute('aria-hidden', 'true');
  if (scrim) scrim.classList.remove('open');
  applyPendingDataRefresh();
}
window.closeWhatsNew = closeWhatsNew;

// Кнопка анонса: показать, куда переехали настройки (шторка ⚙).
function whatsNewOpenSettings() {
  closeWhatsNew();
  openSettingsSheet();
}
window.whatsNewOpenSettings = whatsNewOpenSettings;

// «Показать «Что нового» снова» из раздела «О приложении»: снимаем маркер
// показа и открываем анонс поверх закрытой шторки настроек.
function showWhatsNewAgain() {
  try { localStorage.removeItem(WHATSNEW_KEY); } catch (_) {}
  closeSettingsSheet();
  maybeShowWhatsNew();
}
window.showWhatsNewAgain = showWhatsNewAgain;

async function requestPairCode() {
  if (!PUSH_WORKER_URL) {
    showToast('Синхронизация недоступна: у территории нет Worker\'а', { type: 'error' });
    return;
  }
  try {
    const pid = getProfileId();
    const reqBody = { watchlist: [...watchlist] };
    if (pid) reqBody.profile_id = pid;
    const ep = await currentPushEndpoint();
    if (ep) reqBody.endpoint = ep;
    // failover:false: без profile_id каждый вызов создаёт НОВЫЙ профиль —
    // повтор на второй адрес при потерянном ответе плодил бы сирот в KV.
    // Живой адрес выбирается заранее (ensureWorkerHost).
    await ensureWorkerHost();
    const r = await workerFetch('/profile/link-code', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(reqBody),
    }, { failover: false });
    let data = null;
    try { data = await r.json(); } catch (_) {}
    if (r.status === 404 && data && data.error === 'profile_not_found') {
      clearProfileLink();
      showToast('Профиль не найден на сервере — связка сброшена, получите код заново', { type: 'error' });
      renderSyncSheet();
      return;
    }
    if (!r.ok || !data || !data.ok) {
      showToast('Не удалось получить код: сервер территории недоступен или устарел', { type: 'error' });
      return;
    }
    if (!pid) setProfileLink(data.profile_id, data.updated_at);
    _syncCodeShown = data.code;
    renderSyncSheet();
  } catch (_) {
    showToast('Не удалось получить код: нет сети', { type: 'error' });
  }
}
window.requestPairCode = requestPairCode;

let pairLinkPending = false;
async function submitPairCode() {
  if (pairLinkPending) return;
  if (getProfileId()) {
    renderSyncSheet();
    showToast('Устройство уже связано. Проверьте номер профиля в настройках.', { type: 'info' });
    return;
  }
  const inp = document.getElementById('sync-code-input');
  const code = ((inp && inp.value) || '').replace(/[\s-]/g, '');
  if (!code || /^\d{1,5}$/.test(code)) {
    showToast('Введите все 6 цифр с первого устройства', { type: 'error' });
    return;
  }
  if (!PUSH_WORKER_URL) return;
  const button = document.getElementById('sync-code-submit');
  pairLinkPending = true;
  if (button) button.disabled = true;
  try {
    const sentOps = new Map(profileSessionOps);
    const reqBody = { code: code, watchlist: [...watchlist] };
    const ep = await currentPushEndpoint();
    if (ep) reqBody.endpoint = ep;
    // failover:false: код сжигается при успехе — повтор на второй адрес при
    // потерянном ответе дал бы «code_not_found» на уже связанном профиле.
    await ensureWorkerHost();
    if (getProfileId()) { renderSyncSheet(); return; }
    const r = await workerFetch('/profile/link', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(reqBody),
    }, { failover: false });
    let data = null;
    try { data = await r.json(); } catch (_) {}
    if (r.status === 404 && data?.error === 'profile_not_found') {
      showToast('Профиль с первого устройства не найден. Откройте на нём синхронизацию устройств.', { type: 'error' });
      return;
    }
    if (r.status === 404 && data?.error === 'code_not_found') {
      showToast('Код не найден. Получите новый на первом устройстве и введите его здесь в течение 10 минут.', { type: 'error' });
      return;
    }
    if (!r.ok || !data || !data.ok) {
      showToast('Не удалось связать: сервер территории недоступен или устарел', { type: 'error' });
      return;
    }
    if (!data.profile_id || !Number.isFinite(data.updated_at) || !Array.isArray(data.watchlist)
        || (getProfileId() && getProfileId() !== data.profile_id)) {
      showToast('Не удалось подтвердить профиль. Сохраните старую картотеку.', { type: 'error' });
      return;
    }
    setProfileLink(data.profile_id, data.updated_at);
    if (getProfileId() !== data.profile_id) {
      showToast('Браузер не сохранил профиль. Оставьте старую картотеку и повторите в обычной вкладке.', { type: 'error' });
      return;
    }
    // Учитываем изменения ★, сделанные во время запроса. При неполном
    // объединении оставляем недостающие локальные дела для синхронизации.
    const merged = new Set(data.watchlist.map(canonCaseNumber));
    for (const [number, op] of sentOps) {
      if (profileSessionOps.get(number) === op) profileSessionOps.delete(number);
    }
    for (const number of watchlist) {
      if (!merged.has(canonCaseNumber(number))) profileSessionOps.set(number, 'add');
    }
    _saveProfileOps();
    _adoptServerWatchlist(_applySessionOps(data.watchlist));
    if (profileSessionOps.size) { markProfileDirty(); scheduleWatchlistSync(); }
    renderSyncSheet();
    showToast('Устройства связаны: общих дел — ' + watchlist.size, { type: 'success' });
  } catch (_) {
    showToast('Не удалось связать: нет сети', { type: 'error' });
  } finally {
    pairLinkPending = false;
    if (button) button.disabled = false;
  }
}
window.submitPairCode = submitPairCode;

async function unlinkThisDevice() {
  if (!confirm('Отвязать это устройство от общего набора звёзд? Текущие звёзды '
      + 'останутся на устройстве, на других устройствах ничего не изменится.')) {
    return;
  }
  // Сначала снимаем привязку с push-подписки в KV (иначе следующий /subscribe
  // вернул бы profile_id и устройство перевязалось бы само). Сбой сети —
  // отвязку НЕ делаем: полуотвязанное состояние хуже честного отказа.
  const ep = await currentPushEndpoint();
  if (ep && PUSH_WORKER_URL) {
    try {
      const r = await workerFetch('/profile/unlink', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ endpoint: ep, watchlist: [...watchlist] }),
      });
      if (!r.ok && r.status !== 404) { // 404 — записи в KV уже нет, отвязка чисто локальная
        showToast('Не удалось отвязать: сервер недоступен, попробуйте позже', { type: 'error' });
        return;
      }
    } catch (_) {
      showToast('Не удалось отвязать: нет сети, попробуйте позже', { type: 'error' });
      return;
    }
  }
  clearProfileLink();
  _syncCodeShown = null; // код вёл на покинутый профиль — показывать нечего
  renderSyncSheet();
  showToast('Устройство отвязано — звёзды остались локальными', { type: 'info' });
}
window.unlinkThisDevice = unlinkThisDevice;

// Получение (или перевыпуск) персонального токена фида. Возвращает токен
// или '' при ошибке (тосты показывает сам). Без профиля Worker создаёт
// профиль из локального набора — поэтому вызов неидемпотентен и идёт как
// link-code: ensureWorkerHost + failover:false (повтор на второй адрес
// плодил бы профили-сироты в KV).
async function requestCalendarFeed(regenerate) {
  if (!PUSH_WORKER_URL) {
    showToast('Календарь недоступен: у территории нет Worker\'а', { type: 'error' });
    return '';
  }
  try {
    const pid = getProfileId();
    const reqBody = { watchlist: [...watchlist] };
    if (pid) reqBody.profile_id = pid;
    if (regenerate) reqBody.regenerate = true;
    const ep = await currentPushEndpoint();
    if (ep) reqBody.endpoint = ep;
    await ensureWorkerHost();
    const r = await workerFetch('/profile/calendar-token', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(reqBody),
    }, { failover: false });
    let data = null;
    try { data = await r.json(); } catch (_) {}
    if (r.status === 404 && data && data.error === 'profile_not_found') {
      clearProfileLink();
      showToast('Профиль не найден на сервере — связка сброшена, подпишитесь заново', { type: 'error' });
      renderSettingsSheet();
      return '';
    }
    if (!r.ok || !data || !data.ok || !data.token) {
      // Голый 404 «Not Found» — старый Worker территории без этого роута.
      showToast('Не удалось получить ссылку: сервер территории недоступен или устарел', { type: 'error' });
      return '';
    }
    if (!pid) setProfileLink(data.profile_id, data.updated_at);
    setCalFeedToken(data.token);
    renderSettingsSheet();
    if (regenerate) showToast('Ссылка перевыпущена — старая больше не работает', { type: 'success' });
    return data.token;
  } catch (_) {
    showToast('Не удалось получить ссылку: нет сети', { type: 'error' });
    return '';
  }
}
window.requestCalendarFeed = requestCalendarFeed;

// Главная кнопка «в один тап»: токен добывается сам (если ещё нет), затем
// сразу открывается календарь с готовым диалогом подписки. Apple — переход
// на webcal: (системное «Подписаться», PWA остаётся на месте); остальные —
// Google Календарь «добавить по URL». window.open после await может съесть
// попап-блокер (жест уже «остыл») — тогда фолбэк location.href.
async function subscribeCalendar() {
  const btn = document.getElementById('cal-subscribe-btn');
  if (btn) { btn.disabled = true; btn.textContent = 'Подключаем…'; }
  let token = getCalFeedToken();
  if (!token) token = await requestCalendarFeed();
  if (!token) {
    // Тост об ошибке уже показан; вернуть кнопку (renderSyncSheet внутри
    // requestCalendarFeed мог пересобрать модалку — ищем заново).
    const b = document.getElementById('cal-subscribe-btn');
    if (b) { b.disabled = false; b.textContent = CAL_SUBSCRIBE_LABEL; }
    return;
  }
  if (calIsApplePlatform()) {
    window.location.href = calFeedWebcalUrl(token);
  } else {
    const url = calFeedGoogleUrl(token);
    const w = window.open(url, '_blank');
    if (!w) window.location.href = url;
  }
  const b = document.getElementById('cal-subscribe-btn');
  if (b) { b.disabled = false; b.textContent = CAL_SUBSCRIBE_LABEL; }
}
window.subscribeCalendar = subscribeCalendar;

async function copyCalFeedUrl() {
  let token = getCalFeedToken();
  if (!token) token = await requestCalendarFeed(); // копия тоже в один клик
  if (!token) return;
  const url = calFeedWebcalUrl(token);
  try {
    await navigator.clipboard.writeText(url);
    showToast('Ссылка скопирована — вставьте её в календарь с подпиской по адресу (в OWA не работает, там — «Скачать файл»)', { type: 'success', duration: 6000 });
  } catch (_) {
    // Фолбэк без Clipboard API: юрист скопирует из строки «Показать ссылку».
    showToast('Скопируйте ссылку из строки «Показать ссылку»', { type: 'info' });
  }
}
window.copyCalFeedUrl = copyCalFeedUrl;

// «Скачать файл (.ics)»: путь для корпоративного OWA (импорт «Из файла»).
// Открываем https-форму ссылки (не webcal: — её перехватил бы календарь):
// тип text/calendar браузер сохраняет файлом, Worker не меняем. Тот же
// паттерн, что subscribeCalendar: токен сам, window.open + фолбэк от
// попап-блокера (жест «остывает» за await).
async function downloadCalFeed() {
  let token = getCalFeedToken();
  if (!token) token = await requestCalendarFeed();
  if (!token) return;
  const url = calFeedHttpsUrl(token);
  const w = window.open(url, '_blank');
  if (!w) window.location.href = url;
}
window.downloadCalFeed = downloadCalFeed;

async function regenerateCalFeed() {
  if (!confirm('Перевыпустить ссылку календаря? Старая перестанет работать на всех '
      + 'устройствах, где была добавлена, — календарь придётся подключить заново.')) {
    return;
  }
  await requestCalendarFeed(true);
}
window.regenerateCalFeed = regenerateCalFeed;

// Двусторонний reconcile watchlist между клиентом и Worker (KV) после
// `/subscribe`. Покрывает три сценария:
//   1. Локальный пуст, серверный есть → берём с сервера (PWA переустановлена,
//      перенос подписок сохраняет KV).
//   2. Локальный есть, серверный пуст → пушим локальный на сервер. Это
//      случается, когда юрист ставил звёздочки до того, как `/subscribe`
//      успел создать запись в KV (тогда `/watchlist` возвращал 404 и
//      звёздочки не доезжали до сервера); либо когда серверная подписка —
//      свежая (новое устройство), а звёздочки уже были в localStorage.
//   3. Оба непустые и расходятся → не сливаем (риск воскресить только что
//      снятые звёздочки), но если локальный — строгое надмножество, шлём.
function reconcileWatchlistWithServer(serverList) {
  // Устройство связано с профилем → истина живёт в профиле, а аргумент здесь
  // — замороженный снимок sub.watchlist (мог отстать на месяцы). Профильную
  // гидратацию делают applyProfileServerState/loadProfileWatchlist.
  if (getProfileId()) return;
  const server = new Set(
    Array.isArray(serverList) ? serverList.filter((x) => typeof x === 'string') : []
  );
  // Случай 1: локальный пуст → берём с сервера.
  if (watchlist.size === 0 && server.size > 0) {
    // Гидратация с Worker'а: в KV могут лежать номера из прошлых эпох
    // (сырые формы, старый канон) — приводим к текущему канону фронта.
    watchlist = new Set([...server].map(canonCaseNumber).filter(Boolean));
    try {
      localStorage.setItem(WATCHLIST_KEY, JSON.stringify([...watchlist]));
    } catch (_) {}
    if (typeof applyFilters === 'function') {
      try { applyFilters(); } catch (_) {}
    } else if (typeof renderTable === 'function') {
      try { renderTable(); renderMobileCards(); } catch (_) {}
    }
    // Гидратация watchlist с сервера могла сделать пустой watchlist
    // непустым — показать тоггл «Общий ⇄ Мой» (если дайджест уже загружен).
    if (typeof refreshDigestModeVisibility === 'function') {
      try { refreshDigestModeVisibility(); } catch (_) {}
    }
    return;
  }
  // Случай 2 и 3: локальный непуст. Сверим по каноническим формам, есть ли
  // локальные звёздочки, которых нет на сервере — если да, отправим текущий
  // локальный watchlist. Сравнение сырыми строками здесь давало ложный
  // needsPush на каждой загрузке (локальные алиасы vs канон KV).
  const serverCanon = new Set([...server].map(canonCaseNumber));
  let needsPush = false;
  for (const x of watchlist) {
    if (!serverCanon.has(x)) { needsPush = true; break; }
  }
  // В старой подписке могут быть свои ★, которых нет на этом устройстве.
  // До явного объединения по коду не заменяем такой список локальным.
  if (needsPush && oldMoveSite() && [...serverCanon].some(n => !watchlist.has(n))) return;
  if (needsPush) {
    // Дёрнем существующий sync — он уже обрабатывает push-подписку и
    // дебаунс. Без таймаута, чтобы вылилось в /watchlist сразу.
    if (watchlistSyncTimer) clearTimeout(watchlistSyncTimer);
    syncWatchlistToWorker();
  }
}

// Совместимый алиас для старого имени — на случай если он остался в коде/
// расширениях. Внутри — тот же reconcile.
function hydrateWatchlistFromServer(serverList) {
  reconcileWatchlistWithServer(serverList);
}

// Обработка ответа /subscribe. Связанное устройство гидратируется ПРОФИЛЬНЫМ
// набором (profile_updated_at решает по LWW); profile_id в ответе без
// локальной связки — самовосстановление после чистки localStorage: Worker
// помнит привязку в записи подписки. Ответ без профиля — прежний reconcile.
function handleSubscribeResponse(data) {
  if (!data) return;
  if (data.profile_id && !getProfileId()) {
    setProfileLink(data.profile_id, 0);
    applyProfileServerState(data.watchlist, data.profile_updated_at);
    return;
  }
  if (getProfileId()) {
    // Ответ мог прийти без профильных полей (профиль умер / старый Worker):
    // updated_at=0 не новее base_ts, снимок sub.watchlist набор не затирает.
    applyProfileServerState(data.watchlist, data.profile_updated_at);
    return;
  }
  hydrateWatchlistFromServer(data.watchlist);
}

// Тело /subscribe: подписка + profile_id устройства (если связано) — это
// чинит ротацию endpoint: свежая KV-запись привязывается к профилю сразу.
function buildSubscribeBody(sub) {
  const body = sub.toJSON();
  const pid = getProfileId();
  if (pid) body.profile_id = pid;
  return JSON.stringify(body);
}

function maybeShowWatchlistHint() {
  try {
    if (localStorage.getItem(WATCHLIST_HINT_KEY)) return;
    localStorage.setItem(WATCHLIST_HINT_KEY, '1');
  } catch (_) { return; }
  setTimeout(() => {
    showToast(
      '🔔 Push включён. Поставь ☆ на нужных делах — push будут приходить только по ним. '
      + 'Без звёздочек получаешь все обновления.',
      { duration: 8000 }
    );
  }, 800);
}

function urlBase64ToUint8(b64) {
  const pad = '='.repeat((4 - b64.length % 4) % 4);
  const raw = atob((b64 + pad).replace(/-/g, '+').replace(/_/g, '/'));
  return Uint8Array.from([...raw].map(c => c.charCodeAt(0)));
}

// Ключ localStorage, в котором запоминается OWNER_SECRET после успешной
// первой пометки устройства владельцем. Нужен для автопометки при
// переподписке (FCM/Mozilla периодически выдают новый endpoint, и без
// сохранённого секрета пришлось бы каждый раз заходить с ?owner=...).
const OWNER_SECRET_KEY = lsKey('owner_secret');

async function markAsOwner(reg) {
  if (!PUSH_WORKER_URL) return; // push у территории отключён (нет Worker'а)
  // Помечает текущую подписку как «владельческую» — тестовые пуши
  // (digest_only / force_postponement) полетят только сюда.
  // Источники секрета (приоритет сверху вниз):
  //   1) URL-параметр ?owner=<OWNER_SECRET> — первичная активация;
  //   2) localStorage[OWNER_SECRET_KEY] — авторепометка при переподписке.
  const params = new URLSearchParams(window.location.search);
  const urlSecret = params.get('owner');
  let secret = urlSecret;
  if (!secret) {
    try { secret = localStorage.getItem(OWNER_SECRET_KEY); } catch (_) {}
  }
  if (!secret) return;
  const sub = await reg.pushManager.getSubscription();
  if (!sub) {
    if (urlSecret) {
      console.warn('markAsOwner: подписка ещё не оформлена, нажмите 🔔 и повторите');
    }
    return;
  }
  try {
    const r = await workerFetch('/mark-owner', {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'Authorization': 'Bearer ' + secret,
      },
      body: JSON.stringify({ endpoint: sub.endpoint }),
    });
    if (r.ok) {
      // Запоминаем секрет на устройстве, чтобы при следующей ротации
      // endpoint'а (FCM делает это сам через ~неделю-месяц) подписка
      // снова автоматически помечалась владельцем без захода по URL.
      try { localStorage.setItem(OWNER_SECRET_KEY, secret); } catch (_) {}
      if (urlSecret) {
        // Первичная активация по ?owner=… — чистим адресную строку и
        // показываем уведомление. Тихую авто-репометку не трогаем.
        params.delete('owner');
        const newSearch = params.toString();
        const newUrl = window.location.pathname + (newSearch ? '?' + newSearch : '') + window.location.hash;
        history.replaceState(null, '', newUrl);
        showToast('✅ Это устройство помечено как владелец. Тестовые push будут приходить только сюда.', { type: 'success', duration: 6000 });
      }
    } else if (urlSecret) {
      const text = await r.text();
      console.warn('markAsOwner: ' + r.status + ' ' + text);
      showToast('Не удалось пометить устройство: ' + r.status + ' (см. консоль)', { type: 'error', duration: 6000 });
    } else {
      // Тихий сбой при авто-репометке — не пугаем пользователя alert'ом.
      // Если секрет в localStorage протух (его сменили), сбрасываем,
      // чтобы не дёргать /mark-owner на каждый /subscribe.
      if (r.status === 401) {
        try { localStorage.removeItem(OWNER_SECRET_KEY); } catch (_) {}
        console.warn('markAsOwner: сохранённый owner_secret отвергнут (401), сброшен');
      } else {
        console.warn('markAsOwner: авто-репометка вернула ' + r.status);
      }
    }
  } catch (e) {
    console.warn('markAsOwner exception:', e);
  }
}

async function confirmPushSubscription(response) {
  const data = response.ok && await response.json();
  const pid = getProfileId();
  if (!data || !data.ok || !Array.isArray(data.watchlist) || (pid && data.profile_id !== pid)) {
    throw Error('Сервер не подтвердил подписку');
  }
  handleSubscribeResponse(data);
}

async function subscribeToPush(reg) {
  if (!PUSH_WORKER_URL) return false; // push у территории отключён (нет Worker'а)
  // Подписка ВСЕГДА после клика пользователя — иначе iOS глушит запрос разрешения.
  try {
    const perm = await Notification.requestPermission();
    if (perm !== 'granted') return false;
    const sub = await reg.pushManager.subscribe({
      userVisibleOnly: true,
      applicationServerKey: urlBase64ToUint8(VAPID_PUBLIC_KEY),
    });
    const r = await workerFetch('/subscribe', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: buildSubscribeBody(sub),
    });
    await confirmPushSubscription(r);
    console.log('Push-подписка активирована');
    // Если зашли с ?owner=<secret> и только что подписались — сразу метим владельца.
    await markAsOwner(reg);
    // Если у юриста уже были отмечены дела до включения push — досинкуем
    // их в KV, чтобы первый же крон учёл watchlist.
    if (watchlist.size > 0) scheduleWatchlistSync();
    maybeShowWatchlistHint();
    return true;
  } catch (e) {
    showToast('Не удалось подтвердить уведомления. Сохраните старую подписку и повторите попытку.', { type: 'error' });
    console.warn('Push-подписка не удалась:', e);
    return false;
  }
}

// Состояние push на ЭТОМ устройстве — строка в шторке «Настройки» (до
// 03.09.2026 — колокольчик в шапке, injectPushBell). Раньше кнопка исчезала
// после подписки, а там, где подписка невозможна (iOS Safari без установки
// на «Домой», запрещённые уведомления), не появлялась вовсе — юрист не мог
// понять, подписан ли он (вопрос 17.07.2026); теперь состояние всегда
// написано словами. Состояния: 'ready' — можно подписаться (кнопка =
// подписка); 'on' — подписка активна; 'ios-install' — нужен ярлык на
// «Домой»; 'denied' — уведомления запрещены для сайта в браузере; 'none' —
// push недоступен (нет Worker'а / нет Push API). ⚠️ В шапку ничего не
// вставляется: капсул там ровно три (⚙, тема, «Обновить»).
function setPushUiState(state, onReadyClick) {
  _pushUi = { state: state || 'none', onReadyClick: onReadyClick || null };
  const sheet = document.getElementById('settings-sheet');
  if (sheet && sheet.classList.contains('open')) renderSettingsSheet();
}

// Клик «Включить уведомления» в настройках — обработчик, переданный
// setupPushNotifications (подписка ТОЛЬКО по явному клику, см. там).
function settingsPushEnable() {
  if (!['ready','retry'].includes(_pushUi.state) || typeof _pushUi.onReadyClick !== 'function') return;
  _pushUi.onReadyClick();
}
window.settingsPushEnable = settingsPushEnable;

// Переезд доступен также в обычной вкладке и без подписки на уведомления.
function oldMoveSite() {
  if (typeof location === 'undefined') return null;
  const slug = STORAGE_NS || 'hmao';
  const labels = new Map([
    ['hmao', 'ХМАО'], ['tyumen', 'Тюменская область'],
    ['ural', 'Свердловская область и ЯНАО'], ['bashkortostan', 'Башкортостан'],
  ]);
  // Совпасть должны и настройки картотеки, и адрес старой установки.
  if (!labels.has(slug) || PUSH_WORKER_URL !== 'https://api-' + slug + '.delosud.ru') return null;
  const repo = slug === 'hmao' ? 'dashboard' : 'dashboard-' + slug;
  const pages = location.origin === 'https://selivanovas.github.io' && location.pathname.startsWith('/' + repo + '/');
  const gateway = location.origin === 'https://api2-' + slug + '.delosud.ru' && location.pathname.startsWith('/site/');
  if (!pages && !gateway) return null;
  return {slug, label:labels.get(slug), url:'https://delosud.ru/' + slug + '/'};
}

async function hmaoPilotDigest(salt, value) {
  const bytes = new TextEncoder().encode(salt + ':' + value);
  const hash = new Uint8Array(await crypto.subtle.digest('SHA-256', bytes));
  return Array.from(hash, n => n.toString(16).padStart(2, '0')).join('');
}

function sortedMoveStars(values) {
  return JSON.stringify([...new Set(values.map(canonCaseNumber))].sort());
}

// Доступность подсказки привязана к прежней установке. После скрытия
// инструкция по-прежнему открывается из её настроек.
let moveSite = null;
const MOVE_HIDDEN = lsKey(STORAGE_NS ? 'move_guide_hidden' : 'hmao_move_guide_v2_hidden');

function reopenMoveNotice() {
  if (!moveSite) return;
  closeSettingsSheet();
  const notice = document.getElementById('site-move');
  notice.hidden = false;
  document.getElementById('site-move-title').focus();
}

// Старый пилот мог сохранить неподтверждённые ★ под отпечатком одного
// устройства. Забираем только относящиеся к этому профилю и подписке.
async function oldPilotStarKey(id) {
  if (!Object.keys(localStorage).some(k => k.startsWith('hmao-pilot-pending-stars:'))) return '';
  const endpoint = await currentPushEndpoint();
  if (!endpoint) return '';
  const res = await fetch('https://delosud.ru/iphone-hmao/config.json', {
    cache:'no-store', credentials:'omit', referrerPolicy:'no-referrer', redirect:'error',
  });
  if (!res.ok) throw Error('Не удалось проверить сохранённые ★ iPhone. Попробуйте ещё раз.');
  const pilot = await res.json();
  if (await hmaoPilotDigest(pilot.salt, id) !== pilot.profile ||
      await hmaoPilotDigest(pilot.salt, endpoint) !== pilot.noticeDevice) return '';
  return 'hmao-pilot-pending-stars:' + pilot.noticeDevice;
}

function moveBackupKey(id) { return lsKey((STORAGE_NS ? 'move_stars:' : 'hmao_move_stars:') + id); }

// До первой фоновой сверки сохраняем локальные расхождения для явного
// подтверждения пользователем. Снимок принадлежит только текущему профилю.
let moveCheckedProfile = '';
function rememberMoveStars(id, local, server) {
  if (!id || !oldMoveSite() || !Array.isArray(server) || moveCheckedProfile === id) return;
  const canonical = new Set(server.map(canonCaseNumber));
  const missing = [...local].filter(n => !canonical.has(canonCaseNumber(n)));
  if (missing.length) {
    const key = moveBackupKey(id);
    const saved = JSON.parse(localStorage.getItem(key) || '[]');
    localStorage.setItem(key, JSON.stringify([...new Set([...saved, ...missing])]));
  }
  moveCheckedProfile = id;
}

function setupMoveNotice() {
  const destination = oldMoveSite();
  if (!destination) return;
  const notice = document.getElementById('site-move');
  if (!notice) return;
  const button = document.getElementById('site-move-code');
  const result = document.getElementById('site-move-result');
  moveSite = destination;
  document.getElementById('site-move-title').textContent = 'СберСуд переезжает на delosud.ru · ' + destination.label;
  const link = document.getElementById('site-move-link');
  link.href = destination.url;
  link.textContent = destination.url.slice(8);
  notice.hidden = false;
  try { notice.hidden = localStorage.getItem(MOVE_HIDDEN) === '1'; } catch (_) {}
  let codeTimer;
  document.getElementById('site-move-hide').onclick = () => {
    clearTimeout(codeTimer);
    try { localStorage.setItem(MOVE_HIDDEN, '1'); } catch (_) {}
    notice.hidden = true;
    result.textContent = '';
    notice.querySelectorAll('details').forEach(el => { el.open = false; });
    document.getElementById('btn-settings').focus();
  };
  if (document.getElementById('settings-sheet')?.classList.contains('open')) renderSettingsSheet();

  // Запрашиваем одноразовый код только по нажатию. Прежние локальные ★,
  // отсутствующие в профиле, можно добавить отдельным явным действием.
  let restore = null;
  button.onclick = async () => {
    button.disabled = true;
    clearTimeout(codeTimer);
    result.textContent = '';
    try {
      let id = getProfileId();
      let endpoint = '', previousStars = [];
      // Если локальная связка утеряна, действующая подписка может ещё
      // помнить прежний профиль и его календарь. Сначала восстанавливаем их.
      if (!id && navigator.serviceWorker && 'PushManager' in window) {
        const reg = await navigator.serviceWorker.getRegistration();
        const sub = reg && await reg.pushManager.getSubscription();
        if (sub && !getProfileId()) {
          const res = await workerFetch('/subscribe', {
            method:'POST', headers:{'Content-Type':'application/json'}, body:buildSubscribeBody(sub),
          });
          if (!res.ok) throw Error('Не удалось проверить прежние подписки. Попробуйте ещё раз.');
          const data = await res.json();
          if (!Array.isArray(data.watchlist)) throw Error('Не удалось прочитать список ★. Попробуйте ещё раз.');
          if (data.profile_id) handleSubscribeResponse(data);
          else previousStars = data.watchlist;
          endpoint = sub.endpoint;
        }
        id = getProfileId();
      }
      if (id && (isProfileDirty() || profileSessionOps.size)) {
        markProfileDirty();
        scheduleWatchlistSync();
        throw Error('Дождитесь синхронизации ★ дел и попробуйте снова.');
      }
      if (restore && restore.id !== id) restore = null;
      if (restore) {
        const union = [...new Set([...restore.remote, ...restore.missing, ...watchlist])];
        const res = await workerFetch('/profile/watchlist', {
          method: 'POST', headers: {'Content-Type':'application/json'},
          body: JSON.stringify({profile_id:id, base_ts:restore.updatedAt, watchlist:union}),
        }, {failover:false});
        restore = null;
        button.textContent = 'Получить код для ★ дел';
        if (!res.ok) throw Error('Список изменился. Получите свежий код.');
        const merged = await res.json();
        if (!merged.ok || !Number.isFinite(merged.updated_at) || !Array.isArray(merged.canonical)
            || sortedMoveStars(merged.canonical) !== sortedMoveStars(union) || getProfileId() !== id || isProfileDirty() || profileSessionOps.size) {
          throw Error('Проверьте ★ дела в старом приложении.');
        }
        applyProfileServerState(merged.canonical, merged.updated_at);
      }
      await ensureWorkerHost();
      const localStars = [...watchlist];
      const sentOps = new Map(profileSessionOps);
      const seed = new Set([...previousStars, ...localStars]);
      for (const [number, operation] of sentOps) {
        if (operation === 'del') seed.delete(number);
      }
      const body = id ? {profile_id:id} : {watchlist:[...seed]};
      if (!id && endpoint) body.endpoint = endpoint;
      if (getProfileId() !== id) throw Error('Профиль изменился. Получите код ещё раз.');
      const r = await workerFetch('/profile/link-code', {
        method: 'POST', headers: {'Content-Type':'application/json'}, body: JSON.stringify(body),
      }, {failover:false});
      if (!r.ok) throw Error('Не удалось получить код. Попробуйте ещё раз.');
      const pair = await r.json();
      if (!pair.ok || !pair.profile_id || (id && pair.profile_id !== id) || !/^\d{6}$/.test(pair.code) || !Number.isFinite(pair.updated_at)
          || !Array.isArray(pair.watchlist) || getProfileId() !== id || (id && (isProfileDirty() || profileSessionOps.size))) {
        throw Error('Проверьте профиль и ★ дела в старом приложении.');
      }
      if (!id) {
        setProfileLink(pair.profile_id, pair.updated_at);
        id = pair.profile_id;
        if (getProfileId() !== id) throw Error('Браузер не сохранил профиль. Откройте обычную вкладку и повторите.');
      }
      if (!body.profile_id) {
        // У неподключённого устройства отметки уже вошли в первый снимок.
        // Сохраняем правки, сделанные во время запроса.
        for (const [number, op] of sentOps) {
          if (profileSessionOps.get(number) === op) profileSessionOps.delete(number);
        }
        _saveProfileOps();
        if (profileSessionOps.size || sortedMoveStars([...watchlist]) !== sortedMoveStars(localStars)) {
          markProfileDirty();
          scheduleWatchlistSync();
          throw Error('Список ★ изменился. Дождитесь синхронизации и получите код ещё раз.');
        }
      }
      const backupKey = moveBackupKey(id);
      const legacyKey = destination.slug === 'hmao' ? await oldPilotStarKey(id) : '';
      const legacy = legacyKey ? JSON.parse(localStorage.getItem(legacyKey) || '[]') : [];
      const remote = new Set(pair.watchlist.map(canonCaseNumber));
      if (getProfileId() !== id || isProfileDirty() || profileSessionOps.size) {
        throw Error('Профиль или список ★ изменился. Получите код ещё раз.');
      }
      const saved = JSON.parse(localStorage.getItem(backupKey) || '[]');
      const missing = [...new Set([...saved, ...legacy, ...watchlist])].filter(value => !remote.has(canonCaseNumber(value)));
      if (missing.length) {
        restore = {id, remote:pair.watchlist, updatedAt:pair.updated_at, missing};
        localStorage.setItem(backupKey, JSON.stringify(missing));
        button.textContent = 'Сохранить эти ★ и получить код';
        result.textContent = 'Только здесь отмечено дел: ' + missing.length + '. Добавить их в общий список?';
        return;
      }
      // При первой связке в набор могли добавиться дела из прежней push-подписки.
      if (!body.profile_id) _adoptServerWatchlist(pair.watchlist);
      localStorage.removeItem(backupKey);
      if (legacyKey) localStorage.removeItem(legacyKey);
      if (notice.hidden) return;
      result.textContent = 'Ваш код ' + fmtPairCode(pair.code) + ' · Дел со ★ в профиле — ' + remote.size + '. Никому не сообщайте код.';
      codeTimer = setTimeout(() => { result.textContent = 'Срок действия кода истёк. Получите новый код.'; }, 600000);
    } catch (error) {
      result.textContent = error instanceof TypeError ? 'Проверьте соединение и попробуйте ещё раз.' : error.message;
    } finally {
      button.disabled = false;
    }
  };
}

async function setupPushNotifications(reg) {
  if (!PUSH_WORKER_URL) return; // push у территории отключён (нет Worker'а)
  if (!('PushManager' in window)) {
    // iOS Safari даёт Push API только установленным на «Домой» приложениям —
    // в обычной вкладке молчание выглядело как «подписки нет и не будет».
    // Показываем подсказку-колокольчик. Прочие браузеры без Push API
    // (старые Safari < 16.4) — как раньше, без кнопки.
    const ua = navigator.userAgent || '';
    const isIOS = /iPad|iPhone|iPod/.test(ua)
      || (ua.indexOf('Macintosh') !== -1 && 'ontouchend' in document);
    const standalone = window.navigator.standalone === true
      || (window.matchMedia && window.matchMedia('(display-mode: standalone)').matches);
    if (isIOS && !standalone) setPushUiState('ios-install');
    return;
  }
  if (Notification.permission === 'denied') {
    setPushUiState('denied');
    return;
  }

  // Если подписка уже есть — освежаем её на Worker (TTL мог истечь)
  const existing = await reg.pushManager.getSubscription();
  if (existing) {
    try {
      const r = await workerFetch('/subscribe', {
        method: 'POST', headers: { 'Content-Type': 'application/json' },
        body: buildSubscribeBody(existing),
      });
      await confirmPushSubscription(r);
      markAsOwner(reg);
      setPushUiState('on');
    } catch (_) {
      // Не отписываем устройство при ошибке сети. Повтор не создаёт новую подписку.
      setPushUiState('retry', () => setupPushNotifications(reg));
    }
    return;
  }

  // Подписки нет → строка «Выключены» + кнопка, ждём ЯВНОГО клика — даже если
  // разрешение на уведомления уже выдано. Разрешение общее на весь домен
  // selivanovas.github.io, а дашбордов на нём два (ХМАО и Урал): тихая
  // автоподписка при granted означала бы, что сотрудник одной территории,
  // случайно открывший дашборд другой, незаметно подписывается на её пуши
  // (решение юриста 16.07.2026 — только по клику). Побочный эффект: если
  // браузер потерял подписку, для восстановления тоже нужен клик — кнопка
  // просто появится снова. При уже выданном разрешении клик проходит без
  // системного диалога.
  setPushUiState('ready', async () => {
    const btn = document.getElementById('st-push-btn');
    if (btn) btn.disabled = true;
    const ok = await subscribeToPush(reg);
    if (ok) setPushUiState('on');
    else {
      const b = document.getElementById('st-push-btn');
      if (b) b.disabled = false;
    }
  });
}

// Возврат сети: сбросить метку «офлайн» и тихо подтянуть свежий снимок.
// Уход в офлайн — только перерисовать подпись в шапке.
window.addEventListener('online',()=>{
  loadLastDigest();
  _dataFromCache=false;
  try{renderMeta();}catch(_){}
  if(allCases.length)loadCases(MAIN_JSON_URL,{quiet:true});
  // Дорассылка недопушенных звёзд. Только профильный путь (getProfileId):
  // без профиля dirty-флаг не снимается никогда (легаси-путь его не чистит),
  // и каждый возврат сети давал бы холостой POST /watchlist (KV-writes).
  if(getProfileId()&&isProfileDirty())scheduleWatchlistSync();
});
window.addEventListener('offline',()=>{try{renderMeta();}catch(_){}});
// Возврат во вкладку/развёрнутое PWA: главный сценарий недоставки — «сеть
// есть, но адрес Worker'а был недоступен» (блокировка оператора, юрист
// перешёл на Wi-Fi) — событие online при этом НЕ стреляет. Шторма нет:
// только при dirty, дебаунс 600 мс, успешный синк снимает флаг.
document.addEventListener('visibilitychange',()=>{
  if(document.visibilityState==='visible'&&getProfileId()&&isProfileDirty()){
    scheduleWatchlistSync();
  }
});
// Второй слушатель, а не ветка в первом: у них разные условия и разная цена
// ошибки. Установленный PWA живёт открытым сутками — без пинга на возврат во
// вкладку следующий день не засчитался бы вовсе (шторма нет: гейт 30 минут).
document.addEventListener('visibilitychange',()=>{
  if(document.visibilityState==='visible'){try{pingVisit();}catch(_){}}
});
// Автообновление данных при возврате во вкладку (03.09.2026). SW освежает
// data/*.json только на fetch, а установленный PWA живёт открытым сутками:
// утренний снимок висел бы до перезагрузки, и единственным выходом была
// кнопка «Обновить» в шапке — теперь она в настройках как страховка. Гейт
// 10 минут от последней загрузки; офлайн и занятый UI (drawer/шторки —
// uiBusyForRefresh) — пропуск, следующий возврат подхватит. Сам fetch идёт
// через SW (stale-while-revalidate): свежий снимок доедет сообщением
// data-updated штатным путём.
const AUTO_REFRESH_MIN_MS=10*60*1000;
let _lastDataLoadAt=0;
document.addEventListener('visibilitychange',()=>{
  if(document.visibilityState!=='visible'||navigator.onLine===false)return;
  // У дайджеста своя дата проверки. Обновление картотеки не заменяет её.
  refreshDigestIfDue();
  if(!allCases.length)return;
  if(Date.now()-_lastDataLoadAt<AUTO_REFRESH_MIN_MS)return;
  if(uiBusyForRefresh())return;
  _lastDataLoadAt=Date.now();
  loadCases(MAIN_JSON_URL,{quiet:true});
  reloadBankDataset();
});

// Постоянное хранилище: ~7 МБ данных живут в Cache Storage, и best-effort
// хранилище браузер вправе вытеснить при нехватке места. Спрашиваем ОДИН раз:
// Chromium у установленного PWA выдаёт разрешение молча, Firefox покажет
// промпт, в Safari метода нет (feature-detect) — там PWA с домашнего экрана
// и так не подпадает под 7-дневную чистку.
(async function requestPersistentStorage(){
  try{
    if(!navigator.storage||!navigator.storage.persist)return;
    const KEY=lsKey('storage_persist_asked_v1');
    if(localStorage.getItem(KEY)==='1')return;
    if(await navigator.storage.persisted()){localStorage.setItem(KEY,'1');return;}
    const ok=await navigator.storage.persist();
    localStorage.setItem(KEY,'1');
    console.info('Постоянное хранилище:',ok?'выдано':'отказано');
  }catch(_){}
})();

if ('serviceWorker' in navigator) {
  window.addEventListener('load', () => {
    navigator.serviceWorker.register('./service-worker.js')
      .then(reg => {
        console.log('SW зарегистрирован:', reg.scope);
        // Принудительная проверка обновления SW при каждом запуске —
        // iOS PWA иначе ждёт сутки до проверки. Без этого правки CSS
        // не доезжают до уже установленного на домашний экран приложения.
        reg.update().catch(()=>{});
        // Ждём активации SW перед подпиской на push
        if (reg.active) {
          setupPushNotifications(reg);
        } else {
          navigator.serviceWorker.ready.then(r => setupPushNotifications(r));
        }
      })
      .catch(err => console.warn('SW не зарегистрировался:', err));
  });

  // Когда новый SW взял контроль (skipWaiting + clients.claim) — перезагружаем,
  // чтобы свежий fetch-handler сразу применился к открытой странице.
  let previousController = navigator.serviceWorker.controller;
  let _swReloaded = false;
  navigator.serviceWorker.addEventListener('controllerchange', () => {
    const current = navigator.serviceWorker.controller;
    const updating = previousController && current && previousController !== current;
    previousController = current;
    // Первая активация уже обслуживает новые запросы. Перезапуск в этот
    // момент прерывал первую загрузку картотеки на только что добавленном iPhone.
    if (!updating || _swReloaded) return;
    _swReloaded = true;
    window.location.reload();
  });

  // SW шлёт postMessage при клике по пушу, если окно уже открыто, и когда
  // фоновая ревалидация принесла свежий data/*.json (см. «Свежесть данных»).
  navigator.serviceWorker.addEventListener('message', (event) => {
    const data = event.data || {};
    if (data.type === 'open-digest') {
      // Фокус существующего окна не запускает DOMContentLoaded.
      pendingShowBeacon = true;
      loadLastDigest();
      return;
    }
    if (data.type === 'data-updated') {
      if (data.url === new URL('./data/last_digest.json', location.href).href) {
        // После медленного ответа SW уже записал свежую копию. Без второго запроса.
        readJsonFromCache('./data/last_digest.json').then(applyLastDigest);
      } else onDataUpdated(data.url);
    }
  });
}

/* ========== Последний дайджест (свёртываемый блок + beacon) ========== */

const DIGEST_COLLAPSED_KEY = lsKey('digest_collapsed');
const DIGEST_LAST_SEEN_KEY = lsKey('digest_last_seen_at');
// Выбранный пользователем вид блока «Дайджест»: 'general' | 'mine'.
// Тоггл «Общий ⇄ Мой» в шапке блока. URL ?mine=1 (из click_url push'а)
// устанавливает начальное значение, дальше — управляется кнопкой.
// Ключ 'digest_view_v1' упразднён в v98: режим «★ Мои» един для таблицы и
// дайджеста и живёт в filter_mine_v1 (см. миграцию при инициализации
// filterMineActive).
// generated_at уже показанного дайджеста — для записи в localStorage в момент показа.
let currentDigestGeneratedAt = null;
let digestLoaded = false;
let _digestRequest = null;
let _lastDigestCheckAt = 0;
// Флаг: SW прислал postMessage, но дайджест ещё не загрузился.
let pendingShowBeacon = false;
// Кэш общего HTML и контекста дайджеста. Заполняется в loadLastDigest и
// переиспользуется в setDigestView, чтобы переключение «Общий ⇄ Мой» не
// требовало повторного fetch.
let _digestGeneralHtml = null;
let _digestContext = null;
let _digestViewMode = 'general';
// Дата последнего дайджеста ({full, short, time}) — шапку перерисовывает и
// setDigestView при смене раздела, а объекта data у него нет.
let _digestTitleDate = null;

// Шапка блока: «Дайджест» → пилюля «★ Мои» (в разделе «Мои») → зелёный бейдж
// даты. Рисуется ЦЕЛИКОМ и из loadLastDigest, и из setDigestView: заголовок
// строится при загрузке, а раздел переключается позже — без общего рендера
// пилюля появлялась бы только при перезагрузке страницы.
//
// ⚠️ Пилюля идёт по РЕЖИМУ, а не по наличию своих событий: при пустом
// watchlist (или когда по звёздам сегодня тихо) buildMineHtml отдаёт общий
// дайджест с плашкой «показан общий дайджест» — плашка это и объясняет, а
// шапка называет выбранный раздел. Гейти мы её по факту находок, у юриста с
// нулём звёзд подпись не появилась бы вовсе и выглядела бы поломкой.
function renderDigestTitle() {
  const titleEl = document.getElementById('digest-title');
  if (!titleEl) return;
  titleEl.innerHTML = '';
  titleEl.appendChild(document.createTextNode('Дайджест'));
  if (_digestViewMode === 'mine') {
    titleEl.insertAdjacentHTML('beforeend', mineScopePillHtml());
  }
  const date = _digestTitleDate;
  if (date) {
    const pill = document.createElement('span');
    pill.className = 'digest-date-pill';
    pill.textContent = date.full;
    titleEl.appendChild(pill);
    titleEl.title = `${date.full}, ${date.time}`;
  }
}
// Regex номера российского дела: «2-1234/2026», «33-5678/2026», «2а-15/2025».
// Допускаем буквы (а/КГ) после первого числа — встречается в категориях дел.
// Покрывает три типичных формата номеров:
// 1) гражданские дела — «2-216/2026», «33-1234/2025», «2а-77/2026»;
// 2) материалы первой инстанции — «М-626/2026» (заявление до возбуждения дела);
// 3) апелляционные материалы — «33м-15/2025» (редкий, но встречается).
const CASE_NUMBER_RE = /((?:\d{1,3}[А-Яа-яA-Za-z]?|[МMмm])-\d+\/\d{4})/g;

// Минимальная санитизация HTML дайджеста: разрешаем теги, которые понимает
// Telegram (b/i/u/s/a/code/pre/strong/em/br), у ссылок чистим href от
// javascript:. Дополнительно вырезаем дублирующий заголовок «Дайджест dd.mm.yyyy»
// в самом начале (он есть в шапке блока) и финальную ссылку «📊 ...дашборд» —
// мы и так находимся в дашборде.
function sanitizeDigestHtml(html) {
  if (!html) return '';
  const tpl = document.createElement('template');
  tpl.innerHTML = html;
  const ALLOWED = new Set(['B', 'I', 'A', 'BR', 'STRONG', 'EM', 'U', 'S', 'CODE', 'PRE']);
  const walk = (node) => {
    [...node.childNodes].forEach((child) => {
      if (child.nodeType === 1) {
        if (!ALLOWED.has(child.tagName)) {
          // оставляем текст, выкидываем тег
          while (child.firstChild) child.parentNode.insertBefore(child.firstChild, child);
          child.remove();
          return;
        }
        // вычищаем все атрибуты кроме href у <a>
        [...child.attributes].forEach((attr) => {
          if (child.tagName === 'A' && attr.name === 'href') {
            const href = (attr.value || '').trim();
            if (/^javascript:/i.test(href)) child.removeAttribute('href');
            else { child.setAttribute('target', '_blank'); child.setAttribute('rel', 'noopener noreferrer'); }
          } else {
            child.removeAttribute(attr.name);
          }
        });
        walk(child);
      }
    });
  };
  walk(tpl.content);

  // Убираем дублирующий заголовок дайджеста в начале — он уже в шапке
  // свёртываемого блока. И финальную ссылку на сам дашборд — мы и так
  // на нём. Заодно подчищаем висячие переводы строк.
  //
  // Покрываем три формы заголовка, которые порождает бэкенд:
  //   • «📊 Дайджест судебных дел | Суды ХМАО-Югры | dd.mm.yyyy» — Claude
  //     (приходит plain-текстом, без обёртки <b>);
  //   • «📊 Мониторинг дел Сбербанка — dd.mm.yyyy» — template-fallback (в <b>);
  //   • «Дайджест dd.mm.yyyy» — короткий no-changes (в <b>).
  const root = tpl.content;
  // Регулярки заголовков. Каждая должна матчиться в начале строки —
  // используется и для <b>, и для plain-text узла.
  const HEADER_RES = [
    /^Дайджест\s+\d{1,2}\.\d{1,2}\.\d{2,4}\s*$/i,
    /^📊\s*Дайджест\s+судебных\s+дел.*\d{1,2}\.\d{1,2}\.\d{2,4}\s*$/i,
    /^📊\s*Мониторинг\s+дел\s+Сбербанка.*\d{1,2}\.\d{1,2}\.\d{2,4}\s*$/i,
  ];
  const matchesHeader = (s) => HEADER_RES.some((re) => re.test((s || '').trim()));
  const isHeaderTagNode = (n) => n && n.nodeType === 1 && n.tagName === 'B'
    && matchesHeader(n.textContent || '');
  const isDashboardLink = (n) => n && n.nodeType === 1 && n.tagName === 'A'
    && /дашборд|dashboard/i.test(n.textContent || '');
  // Удаляем первый заголовок (в <b>...</b> ИЛИ как голую первую строку
  // текстового узла) и прилегающие пустые переводы строк.
  const first = [...root.childNodes].find(n => n.nodeType !== 3 || (n.nodeValue || '').trim());
  if (isHeaderTagNode(first)) {
    let next = first.nextSibling;
    first.remove();
    while (next && next.nodeType === 3 && /^\s*$/.test(next.nodeValue || '')) {
      const after = next.nextSibling; next.remove(); next = after;
    }
    if (next && next.nodeType === 3) next.nodeValue = next.nodeValue.replace(/^\s+/, '');
  } else if (first && first.nodeType === 3) {
    // Plain-текстовый случай: Claude кладёт заголовок голой строкой в начало,
    // далее идёт «\n\n<b>Сводка:</b>…». Срезаем первую строку, если она —
    // заголовок, и съедаем последующие пустые строки.
    const text = first.nodeValue || '';
    const nlIdx = text.indexOf('\n');
    const firstLine = nlIdx === -1 ? text : text.slice(0, nlIdx);
    if (matchesHeader(firstLine)) {
      const rest = (nlIdx === -1 ? '' : text.slice(nlIdx + 1)).replace(/^\s+/, '');
      first.nodeValue = rest;
    }
  }
  // Удаляем последнюю ссылку «📊 Открыть дашборд» (и текст-обёртку вокруг).
  const last = [...root.childNodes].reverse().find(n => n.nodeType !== 3 || (n.nodeValue || '').trim());
  if (isDashboardLink(last)) {
    let prev = last.previousSibling;
    last.remove();
    while (prev && prev.nodeType === 3 && /^\s*$/.test(prev.nodeValue || '')) {
      const before = prev.previousSibling; prev.remove(); prev = before;
    }
  }

  return tpl.innerHTML;
}

function formatDigestDate(iso) {
  if (!iso) return '';
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return '';
  const day = String(d.getDate()).padStart(2, '0');
  const month = String(d.getMonth() + 1).padStart(2, '0');
  const year = d.getFullYear();
  const hh = String(d.getHours()).padStart(2, '0');
  const mm = String(d.getMinutes()).padStart(2, '0');
  return { full: `${day}.${month}.${year}`, short: `${day}.${month}`, time: `${hh}:${mm}` };
}

function refreshDigestIfDue() {
  if (navigator.onLine !== false && Date.now() - _lastDigestCheckAt >= AUTO_REFRESH_MIN_MS) {
    loadLastDigest();
  }
}

// Нажатие на уведомление и возврат из фона часто приходят одновременно.
function loadLastDigest() {
  if (!_digestRequest) {
    _digestRequest = fetchWithTimeout('./data/last_digest.json', FETCH_TIMEOUT_MS)
      .then(r => r.json())
      .then(applyLastDigest)
      .catch(e => console.warn('Не удалось загрузить дайджест:', e))
      .finally(() => {
        _digestRequest = null;
        // Повторный клик по push должен открыть и уже знакомый выпуск.
        if (pendingShowBeacon && digestLoaded) {
          pendingShowBeacon = false;
          showDigestBeacon();
        }
      });
  }
  return _digestRequest;
}

async function applyLastDigest(data) {
  const block = document.getElementById('digest-block');
  const body = document.getElementById('digest-body');
  if (!block || !body || typeof data?.html !== 'string' || !data.html.trim()
      || typeof data.generated_at !== 'string') return;
  const titleDate = formatDigestDate(data.generated_at);
  if (!titleDate) return;
  // Время внутри дня у VPS и резервного исполнителя бывает в разных поясах.
  // Старый офлайн-снимок не должен вытеснить выпуск за более поздний день.
  if (digestLoaded && data.generated_at.slice(0, 10) < currentDigestGeneratedAt.slice(0, 10)) return;
  _lastDigestCheckAt = Date.now();
  if (data.generated_at === currentDigestGeneratedAt) return;
  const firstLoad = !digestLoaded;
  try {
    // Кэшируем общий HTML — переключение «Общий ⇄ Мой» больше не требует
    // повторного fetch и переживает любое количество переключений.
    _digestGeneralHtml = sanitizeDigestHtml(data.html);
    // Контекст — ленивый: грузим только если он понадобится для mine-режима
    // (либо стартовый ?mine=1 / сохранённый выбор, либо при первом клике).
    _digestContext = null;

    _digestTitleDate = titleDate;
    renderDigestTitle();
    document.getElementById('digest-meta').textContent = data.summary || '';
    block.hidden = false;
    currentDigestGeneratedAt = data.generated_at;
    digestLoaded = true;

    // init() учитывает ?mine=1. При повторном чтении важен текущий выбор.
    await setDigestView(filterMineActive ? 'mine' : 'general');
    if (currentDigestGeneratedAt !== data.generated_at) return;
    refreshDigestModeVisibility();

    // Делегированный клик по номерам дел внутри #digest-body.
    if (!body.dataset.caseClickBound) {
      body.addEventListener('click', onDigestBodyClick);
      body.dataset.caseClickBound = '1';
    }

    // Триггеры показа beacon:
    //   1. push (?digest=open / #digest / postMessage от SW),
    //   2. свежий дайджест, который пользователь ещё не видел.
    const url = new URL(window.location.href);
    const fromPush = url.searchParams.get('digest') === 'open' || url.hash === '#digest';
    let lastSeen = null;
    try { lastSeen = localStorage.getItem(DIGEST_LAST_SEEN_KEY); } catch (e) {}
    const isFreshDigest = currentDigestGeneratedAt && lastSeen !== currentDigestGeneratedAt;

    const canShow = firstLoad || block.classList.contains('beacon') || !uiBusyForRefresh();
    if (fromPush || pendingShowBeacon || (isFreshDigest && canShow)) {
      pendingShowBeacon = false;
      showDigestBeacon();
      if (fromPush) {
        url.searchParams.delete('digest');
        if (url.hash === '#digest') url.hash = '';
        history.replaceState(null, '', url.pathname + url.search + url.hash);
      }
      return;
    }

    if (!firstLoad) return;
    // Восстанавливаем сохранённое состояние. Дефолт зависит от ширины:
    // на десктопе (≥1024px) дайджест открыт, чтобы главный контент не прятался
    // за лишний клик; на мобиле свёрнут — там KPI и список важнее, а TL;DR
    // строка под шапкой и так показывает summary.
    const collapsed = localStorage.getItem(DIGEST_COLLAPSED_KEY);
    const isDesktop = window.matchMedia('(min-width: 1024px)').matches;
    const shouldExpand = collapsed === 'false' || (collapsed === null && isDesktop);
    if (shouldExpand) expandDigest({ persist: false });
  } catch (e) {
    console.warn('Не удалось загрузить дайджест:', e);
  }
}


// Маркеры заголовков секций общего дайджеста (Telegram/LLM). LLM выдаёт
// заголовок в формате «<emoji> <b>Текст…</b>» — эмодзи СНАРУЖИ <b>, до
// него; учитываем это в regex. Для группирующих заголовков (🏛 ПЕРВАЯ
// ИНСТАНЦИЯ, ⚖️ АПЕЛЛЯЦИЯ) регекс HEADER матчит, FILTERED — нет:
// группирующие параграфы сохраняем целиком, а блоки дел внутри них —
// относятся к ближайшей следующей FILTERED-секции (📅 Изменения,
// 📄 Опубликованные акты и т.п.).
const SECTION_NEW_RE = /(Новые\s+иски|Новые\s+дела|Новые\s+касс)/i;
// ⚠️ Набор эмодзи держать наравне с `_DIGEST_HEADER_RE` (postprocess.py):
// незнакомый заголовок не сбрасывает состояние машины, и секция наследует
// режим предыдущей. Так «🏦 ИСКИ БАНКА», «📑 Касс. события» и «⚖️🔬 КАССАЦИЯ»
// наследовали 'new' от «📥 Новые дела» апелляции и уходили в mine-версию
// целиком (13.08.2026). Альтернатива ⚖️🔬 обязана стоять ПЕРЕД одиночным ⚖:
// после него в строке идёт 🔬, а не <b>, и класс символов не матчит.
// 📌📊📋 (шапка, сводка, футер) — только здесь: они не фильтруются, но
// обязаны закрывать предыдущую секцию, иначе футер «📌 В производстве…»
// выпадет из mine-версии как «параграф без номера дела».
const SECTION_HEADER_RE = /^(?:\u{2696}\u{FE0F}\u{1F52C}|[\u{1F4E5}\u{1F4C5}\u{1F501}\u{1F500}\u{1F4E8}\u{1F4E4}\u{1F4C4}\u{1F4F0}\u{2696}\u{1F3DB}\u{1F3E6}\u{1F4D1}\u{1F4CC}\u{1F4CA}\u{1F4CB}])\s*\u{FE0F}?\s*<b>/u;
// Фильтруемые секции — списки дел внутри. ⚖️ может быть и группирующим
// («⚖️ АПЕЛЛЯЦИЯ»), и фильтруемым («⚖️ Вынесенные акты»). Различаем по
// SECTION_GROUPING_RE ниже: текст в верхнем регистре без скобок = группа.
// 🏦 «ИСКИ БАНКА» и 📑 «Касс. события» — такие же списки дел, фильтруются.
const SECTION_FILTERED_RE = /^[\u{1F4C5}\u{1F501}\u{1F500}\u{1F4E8}\u{1F4E4}\u{1F4C4}\u{2696}\u{1F3E6}\u{1F4D1}]\s*\u{FE0F}?\s*<b>/u;
// Группирующий заголовок: 🏛/⚖️/⚖️🔬 + UPPERCASE-русский текст без счётчика
// в скобках. Пример: «🏛 ПЕРВАЯ ИНСТАНЦИЯ», «⚖️ АПЕЛЛЯЦИЯ», «⚖️🔬 КАССАЦИЯ».
const SECTION_GROUPING_RE = /^(?:\u{2696}\u{FE0F}\u{1F52C}|[\u{1F3DB}\u{2696}])\s*\u{FE0F}?\s*<b>[А-ЯЁ\s]+<\/b>\s*$/u;
// Футер «📌 В производстве: …» — конец дайджеста, а не пустая группа: на нём
// пост-обработка обязана остановить поиск содержимого группы, иначе последний
// группирующий заголовок («⚖️🔬 КАССАЦИЯ» с выкинутыми делами) остаётся сиротой.
const SECTION_FOOTER_RE = /^\u{1F4CC}\s*\u{FE0F}?\s*<b>/u;
// «🏦 ИСКИ БАНКА» — самостоятельный раздел верхнего уровня: своего
// группирующего заголовка у него нет, но содержимым кассации он не является.
// Для пост-обработки он такая же граница, как футер.
const SECTION_BANK_RE = /^\u{1F3E6}\s*\u{FE0F}?\s*<b>/u;

// Регексп для распознавания «голого» номера дела внутри HTML — должен быть
// ровно тем, что использует enhanceDigestCaseLinks (CASE_NUMBER_RE), плюс
// учитывать суффиксы вида «(2-3719/2025;)».
const MINE_CASE_RE = /<a([^>]*)><b>([^<]+)<\/b><\/a>/g;
// Домен суда из href той же ссылки — единственный способ отличить дела с
// одинаковым номером в разных судах (звёзды исков банка хранятся composite-
// формой «домен|номер»). В HTML это тот же хост, что в details.court_domain.
const MINE_HREF_DOMAIN_RE = /https?:\/\/([^\/"'\s>]+)/;

// Извлечь все номера дел, упомянутые в HTML-фрагменте. Берём первый
// «голый» номер, нормализуем как `_bare_case_number` в Python: до пробела/
// открывающей скобки. Watchlist хранит номер с суффиксом, но в LLM-выдаче
// часто без — поэтому при сравнении нормализуем оба.
function bareCaseNumber(num) {
  return String(num || '').trim().split(/[\s(]/)[0];
}
// Ссылки на дела в HTML-фрагменте: пара {bare, dom}. Домен нужен искам банка
// (см. MINE_HREF_DOMAIN_RE), у остальных дел он просто игнорируется.
function caseRefsInFragment(html) {
  const out = [];
  let m;
  MINE_CASE_RE.lastIndex = 0;
  while ((m = MINE_CASE_RE.exec(html)) !== null) {
    const bare = bareCaseNumber(m[2]);
    if (!bare) continue;
    const dm = MINE_HREF_DOMAIN_RE.exec(m[1] || '');
    out.push({ bare, dom: dm ? dm[1] : '' });
  }
  return out;
}

// Дело из HTML принадлежит mine-набору? Зеркало `_fi_change_matches`
// (delivery.py): сперва канонический bare-номер, затем composite «домен|номер»
// — звезда иска банка хранится только в composite-форме, и без второй проверки
// после починки регекспов секций из mine-версии выпали бы ВСЕ звёздные
// bank-дела. Обе формы прогоняем через canonCaseNumber: карта алиасов знает
// composite-ключи переехавших дел (buildWatchCanonMap).
function mineRefMatches(ref, mineSet) {
  if (!ref || !ref.bare) return false;
  if (mineSet.has(canonCaseNumber(ref.bare))) return true;
  if (!ref.dom) return false;
  return mineSet.has(canonCaseNumber(ref.dom + '|' + ref.bare));
}

// Число в заголовке секции («🏦 <b>ИСКИ БАНКА (21):</b>») считает дела всего
// дайджеста. В mine-версии оно врёт — переписываем по факту оставшихся блоков.
function retitleSectionHeader(header, n) {
  const lines = String(header).split('\n');
  lines[0] = lines[0].replace(/\((\d+)\)/, '(' + n + ')');
  return lines.join('\n');
}

// Фильтр общего HTML дайджеста по mine-набору номеров дел (только watchlist).
// State machine между параграфами: LLM делит дайджест на параграфы по
// двойному \n, и заголовок секции часто оказывается в отдельном
// параграфе от блоков дел этой секции. Идём слева направо, помним
// «текущую секцию»: если она фильтруемая (📅 Изменения, 📄 Акты и т.п.),
// последующие параграфы-блоки фильтруем по mine; группирующие 🏛/⚖️
// оставляем как структуру. Секции «Новые дела» фильтруются так же: новизна
// без звезды больше не делает дело «моим». Параграф-
// заголовок фильтруемой секции откладываем и сохраняем только если
// после него встретился хотя бы один mine-блок (иначе заголовок-сирота
// «📅 Изменения (2):» без содержимого мусорит на странице).
function filterGeneralHtmlByMine(html, mineSet) {
  const paragraphs = String(html).split(/\n{2,}/);
  const kept = [];
  // Состояние секции: 'none' | 'filtered' (пропускаем блоки не из mine) |
  // 'group' (группирующая 🏛/⚖️ — оставляем заголовок, дальше блоки
  // будут до следующего заголовка).
  let section = 'none';
  // Отложенный заголовок фильтруемой секции — добавим в kept только при
  // первом mine-блоке этой секции.
  let pendingFilteredHeader = null;
  // Место уже добавленного заголовка в kept и его исходный текст: по мере
  // сохранения блоков переписываем в нём счётчик (см. retitleSectionHeader).
  let filteredHeaderIdx = -1;
  let filteredHeaderSrc = '';
  let filteredKeptCount = 0;
  for (const para of paragraphs) {
    const trimmed = para.trim();
    if (!trimmed) continue;
    const firstLine = para.split('\n')[0] || '';
    const isHeader = SECTION_HEADER_RE.test(firstLine);
    // Служебные параграфы-разделители «⸻» — в mine-режиме после удаления
    // блоков они становятся «сиротскими» и копят шум. Выкидываем безусловно.
    if (/^[⸻\u{2014}\-—_]+$/u.test(trimmed)) continue;
    if (isHeader) {
      const isNew = SECTION_NEW_RE.test(firstLine);
      const isGrouping = SECTION_GROUPING_RE.test(firstLine.trim());
      const isFiltered = (SECTION_FILTERED_RE.test(firstLine)||isNew) && !isGrouping;
      if (isFiltered) {
        section = 'filtered';
        pendingFilteredHeader = para;
      } else {
        // Группирующие и служебные заголовки оставляем как структуру.
        section = 'group';
        pendingFilteredHeader = null;
        kept.push(para);
      }
      filteredHeaderIdx = -1;
      filteredKeptCount = 0;
      continue;
    }
    // Параграф без заголовка. Что делать — зависит от текущей секции.
    if (section === 'filtered') {
      // Считаем номера дел в параграфе. В блоке-деле первый <a><b>NUM</b></a>
      // — заголовочный номер; если он в mine, оставляем параграф целиком.
      const ref = caseRefsInFragment(para)[0];
      if (!ref) {
        // Параграф без номера дела внутри фильтруемой секции — служебный
        // (разделитель «⸻»). В mine-режиме при пустой секции это пыль:
        // выкидываем, иначе остаются 2-3 ⸻ подряд после удаления блоков.
        continue;
      }
      if (mineRefMatches(ref, mineSet)) {
        if (pendingFilteredHeader) {
          filteredHeaderIdx = kept.length;
          filteredHeaderSrc = pendingFilteredHeader;
          kept.push(pendingFilteredHeader);
          pendingFilteredHeader = null;
        }
        kept.push(para);
        if (filteredHeaderIdx >= 0) {
          filteredKeptCount++;
          kept[filteredHeaderIdx] = retitleSectionHeader(filteredHeaderSrc, filteredKeptCount);
        }
      }
      // иначе — выкидываем (не наш блок).
    } else {
      // Служебный/группирующий контекст — оставляем.
      kept.push(para);
    }
  }
  // Пост-обработка: убрать группирующие заголовки (🏛 ПЕРВАЯ ИНСТАНЦИЯ /
  // ⚖️ АПЕЛЛЯЦИЯ), у которых нет ни одной filtered/new подсекции после
  // (всё внутри было выкинуто фильтром). Иначе остаются «голые» эмодзи.
  const cleaned = [];
  for (let i = 0; i < kept.length; i++) {
    const para = kept[i];
    const firstLine = (para.split('\n')[0] || '').trim();
    const isGrouping = SECTION_GROUPING_RE.test(firstLine);
    if (isGrouping) {
      // Ищем хоть один не-группирующий параграф впереди.
      let hasContent = false;
      for (let j = i + 1; j < kept.length; j++) {
        const fl = (kept[j].split('\n')[0] || '').trim();
        // Границы группы: следующая группа, раздел «🏦 ИСКИ БАНКА» и футер
        // «📌 В производстве…». Без них последний группирующий заголовок
        // («⚖️🔬 КАССАЦИЯ» со всеми делами, выкинутыми фильтром) оставался
        // сиротой — ровно тот мусор, ради которого пост-обработка и написана.
        if (SECTION_GROUPING_RE.test(fl) || SECTION_BANK_RE.test(fl)
            || SECTION_FOOTER_RE.test(fl)) break;
        // Заголовок подсекции («📅 Изменения») сам по себе не контент — в kept
        // он попадает только вместе со своими блоками, их и ищем дальше.
        if (SECTION_HEADER_RE.test(fl)) continue;
        hasContent = true;
        break;
      }
      if (!hasContent) continue;
    }
    cleaned.push(para);
  }
  return cleaned.join('\n\n');
}

// Возвращает HTML персональной версии дайджеста: фильтрует «фильтруемые»
// секции строго по watchlist. Описание актов,
// мотивы и итоги — идентичны Telegram-версии. Если по mine-набору ничего
// не осталось — возвращает { html: generalHtml, fallbackNote, found: 0 }
// (показываем общий + плашка-заметка). Чистая функция, никаких побочек.
function buildMineHtml(generalHtml, ctx) {
  if (watchlist.size === 0) {
    return {
      html: generalHtml,
      fallbackNote: 'У тебя пока нет отслеживаемых дел. Поставь звёздочку в карточке, чтобы получать персональный дайджест. Сейчас показан общий.',
      found: 0,
    };
  }
  // mineSet — в канонических bare-id. Контекст оставлен параметром для
  // совместимости загрузчика, но больше не расширяет набор новыми делами.
  const mineSet = new Set();
  for (const w of watchlist) mineSet.add(canonCaseNumber(w));
  const filtered = filterGeneralHtmlByMine(generalHtml, mineSet);
  // Считаем тем же предикатом, что и фильтр: у исков банка совпадение даёт
  // только composite-форма, и подсчёт по голым номерам обнулял бы found —
  // юрист получал бы «показан общий дайджест» при живых своих делах.
  const cases = caseRefsInFragment(filtered).filter((ref) => mineRefMatches(ref, mineSet));
  if (cases.length === 0) {
    return {
      html: generalHtml,
      fallbackNote: 'По твоим делам сегодня изменений нет — показан общий дайджест.',
      found: 0,
    };
  }
  return {
    html: `<div class="mine-digest-note">★ Только мои дела. По делам: ${cases.length}.</div>${filtered}`,
    fallbackNote: null,
    found: cases.length,
  };
}

// Переключатель «★ Мой» в шапке блока дайджеста. Одна кнопка-toggle:
// нажата — показываем mine-версию (только дела из watchlist),
// отжата — общий дайджест (как в Telegram). Перерисовывает тело без
// перезагрузки. Своего состояния не персистит: единственный источник
// истины — filterMineActive (ключ filter_mine_v1, пишет setMineFilter);
// _digestViewMode — производная от него проекция на вид дайджеста.
async function setDigestView(mode) {
  const body = document.getElementById('digest-body');
  if (!body) return;
  const next = mode === 'mine' ? 'mine' : 'general';
  _digestViewMode = next;
  // Обновляем состояние всех кнопок-тогглов «★ Мои дела» (в шапке
  // дайджеста и в шапке «Ближайшие заседания»).
  const on = next === 'mine';
  document.querySelectorAll('.mine-toggle-btn').forEach((el) => {
    el.classList.toggle('active', on);
    el.setAttribute('aria-pressed', on ? 'true' : 'false');
    el.setAttribute('title', on
      ? 'Показан только список твоих дел. Нажми, чтобы вернуть все.'
      : 'Показать только мои дела');
  });
  // Шапка называет выбранный раздел: пилюля «★ Мои» появляется и исчезает
  // вместе с режимом (заголовок пересобирается целиком).
  renderDigestTitle();
  if (next === 'general') {
    body.innerHTML = _digestGeneralHtml || '';
  } else {
    // Контекст нужен один раз; кэшируем — переключение туда-обратно
    // больше fetch'ей не делает.
    if (!_digestContext) {
      // На медленной сети fetch занимает секунды — показываем спиннер,
      // чтобы переключение не выглядело зависанием. innerHTML ниже
      // перезапишется результатом buildMineHtml.
      body.innerHTML = '<div class="digest-loading"><span class="digest-spinner"></span>Собираю мои дела…</div>';
      const stamp = currentDigestGeneratedAt;
      let context = null;
      try {
        const r = await fetchWithTimeout('./data/last_digest_context.json', FETCH_TIMEOUT_MS);
        context = await r.json();
      } catch (_) {}
      if (stamp !== currentDigestGeneratedAt || _digestViewMode !== next) return;
      _digestContext = context;
    }
    const built = buildMineHtml(_digestGeneralHtml || '', _digestContext);
    if (built.fallbackNote) {
      body.innerHTML = `<div class="mine-digest-note mine-digest-note-fallback">${escapeHtml(built.fallbackNote)}</div>${built.html}`;
    } else {
      body.innerHTML = built.html;
    }
  }
  // Номера дел в новом innerHTML — снова делаем кликабельными.
  enhanceDigestCaseLinks();
  // Тоггл «★ Мой» влияет и на блок «Ближайшие заседания»: в mine-режиме
  // там тоже остаются только дела из watchlist.
  if (typeof renderAnalytics === 'function') {
    try { renderAnalytics(); } catch (_) {}
  }
}
window.setDigestView = setDigestView;

// Минимальный escape для текста плашки-заметки (контент пользовательский
// тут не появляется, но пусть будет на всякий случай).
function escapeHtml(s) {
  return String(s)
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;')
    .replace(/'/g, '&#39;');
}

// Целевой вид дайджеста следует за верхним разделом даже при пустом
// watchlist: buildMineHtml покажет объясняющую плашку. Состав watchlist в
// режиме «Мой» поменялся — пересобираем тело (mineSet изменился). До v98 был
// дефолт «Мой», из-за которого первая же звезда зажигала чип «★ Мои» без
// фильтрации таблицы. Вызываем при изменении watchlist (toggleWatch,
// reconcileWatchlistWithServer) и при загрузке дайджеста.
function refreshDigestModeVisibility() {
  const visible = watchlist.size > 0;
  document.querySelectorAll('.mine-toggle-btn').forEach((el) => {
    el.hidden = !visible;
  });
  syncMobileMineButton();
  const want = filterMineActive ? 'mine' : 'general';
  if (_digestViewMode !== want) {
    // Смена режима: в 'mine' переключаемся только при загруженном общем
    // HTML (иначе нечего фильтровать), в 'general' — безусловно.
    if (want === 'general' || _digestGeneralHtml) setDigestView(want);
  } else if (want === 'mine' && _digestGeneralHtml) {
    // Режим не сменился, но состав watchlist мог — пересобираем mine-тело.
    setDigestView('mine');
  }
}
window.refreshDigestModeVisibility = refreshDigestModeVisibility;

// Оборачивает номера дел в #digest-body в <a class="digest-case-link"
// data-open-drawer="..."> — но только те, что есть в allCases. Идемпотентна:
// уже обёрнутые ссылки не трогает.
//
// Реальные caseNumber могут иметь суффикс «(2-3719/2025;)» — старый номер дела
// после переезда между регистрационными журналами. В дайджесте обычно
// фигурирует только первичный номер. Поэтому строим карту: первичный
// номер (по CASE_NUMBER_RE) → реальный caseNumber для openDrawer.
function buildPrimaryNumberMap() {
  const map = new Map();
  // Обе картотеки: номера из секции «🏦 ИСКИ БАНКА» дайджеста должны быть
  // кликабельны так же, как основные (bank-датасет подгружается фоном —
  // см. enhanceDigestCaseLinks). Основная первой: при совпадении номеров
  // между судами выигрывает основное дело.
  for (const c of allCases.concat(bankLoaded ? bankCases : [])) {
    if (!c.caseNumber) continue;
    CASE_NUMBER_RE.lastIndex = 0;
    const m = CASE_NUMBER_RE.exec(c.caseNumber);
    if (!m) continue;
    const primary = m[0];
    // Первое попадание выигрывает — если две карточки делят первичный номер
    // (что маловероятно), drawer откроется на первой найденной.
    if (!map.has(primary)) map.set(primary, c.caseNumber);
  }
  return map;
}

// Номер дела внутри электронного ИД исполнительного листа
// («86RS0011#2-234/2026#1», формат «регион#дело#номер») — это реквизит
// листа, а не упоминание дела: оборачивать его ссылкой нельзя (жалоба
// юриста 10.08.2026 — ссылка внутри номера листа в строке «выдан ИЛ»).
// Признак — «#» вплотную слева или справа от совпадения. Чистая функция,
// тестируется в node (test_frontend_writs.py).
function caseNumInsideWritId(text, idx, len) {
  return (idx > 0 && text[idx - 1] === '#')
    || text[idx + len] === '#';
}

function enhanceDigestCaseLinks() {
  const body = document.getElementById('digest-body');
  if (!body) return;
  if (!Array.isArray(allCases) || allCases.length === 0) return;
  const primaryToFull = buildPrimaryNumberMap();
  if (primaryToFull.size === 0) return;

  // 1) Существующие <a> (бэкенд уже обернул номер в ссылку на e-justice):
  //    если в тексте ссылки есть номер дела из allCases — навешиваем
  //    data-open-drawer и класс.
  body.querySelectorAll('a').forEach((a) => {
    if (a.classList.contains('digest-case-link')) return;
    CASE_NUMBER_RE.lastIndex = 0;
    const m = CASE_NUMBER_RE.exec(a.textContent || '');
    if (!m) return;
    const full = primaryToFull.get(m[0]);
    if (!full) return;
    a.dataset.openDrawer = full;
    a.classList.add('digest-case-link');
  });

  // 2) Текстовые ноды: ищем номера, оборачиваем в <a>. Не лезем внутрь
  //    уже существующих <a>, чтобы не вкладывать ссылку в ссылку.
  const walker = document.createTreeWalker(body, NodeFilter.SHOW_TEXT, {
    acceptNode(node) {
      let p = node.parentNode;
      while (p && p !== body) {
        if (p.nodeName === 'A') return NodeFilter.FILTER_REJECT;
        p = p.parentNode;
      }
      CASE_NUMBER_RE.lastIndex = 0;
      return CASE_NUMBER_RE.test(node.nodeValue || '') ? NodeFilter.FILTER_ACCEPT : NodeFilter.FILTER_REJECT;
    },
  });
  const textNodes = [];
  let n;
  while ((n = walker.nextNode())) textNodes.push(n);
  textNodes.forEach((node) => {
    const text = node.nodeValue;
    const frag = document.createDocumentFragment();
    let lastIdx = 0;
    let touched = false;
    CASE_NUMBER_RE.lastIndex = 0;
    text.replace(CASE_NUMBER_RE, (match, _g1, idx) => {
      const full = primaryToFull.get(match);
      if (!full) return match;
      // Реквизит листа («…#2-234/2026#1») — не линкуем.
      if (caseNumInsideWritId(text, idx, match.length)) return match;
      touched = true;
      if (idx > lastIdx) frag.appendChild(document.createTextNode(text.slice(lastIdx, idx)));
      const a = document.createElement('a');
      a.className = 'digest-case-link';
      a.href = '#case-' + encodeURIComponent(full);
      a.dataset.openDrawer = full;
      a.textContent = match;
      frag.appendChild(a);
      lastIdx = idx + match.length;
      return match;
    });
    if (touched) {
      if (lastIdx < text.length) frag.appendChild(document.createTextNode(text.slice(lastIdx)));
      node.parentNode.replaceChild(frag, node);
    }
  });

  // 3) В дайджесте остались номера, не найденные ни в одной карте (секция
  //    «🏦 ИСКИ БАНКА» при ещё не загруженном датасете) — подгружаем
  //    bank-список фоном и оживляем ссылки повторно. Однократно: после
  //    загрузки bankLoaded=true и триггер больше не срабатывает.
  if (bankFileExists && !bankLoaded && !bankListLoading) {
    const bodyText = body.textContent || '';
    CASE_NUMBER_RE.lastIndex = 0;
    let m, needBank = false;
    while ((m = CASE_NUMBER_RE.exec(bodyText))) {
      if (!primaryToFull.has(m[0])) { needBank = true; break; }
    }
    if (needBank) loadBankDataset().then(() => enhanceDigestCaseLinks());
  }
}

function onDigestBodyClick(e) {
  const link = e.target.closest('[data-open-drawer]');
  if (!link) return;
  e.preventDefault();
  const caseNumber = link.dataset.openDrawer;
  const block = document.getElementById('digest-block');
  const wasBeacon = block && block.classList.contains('beacon');
  if (wasBeacon) closeDigestBeacon({ keepExpanded: false });
  // Даём beacon-анимации завершиться, чтобы drawer выезжал на «спокойный» фон.
  setTimeout(() => openDrawer(caseNumber), wasBeacon ? 230 : 0);
}

function toggleDigest() {
  const block = document.getElementById('digest-block');
  if (!block) return;
  if (block.classList.contains('expanded')) collapseDigest();
  else { expandDigest(); refreshDigestIfDue(); }
}

function expandDigest(opts = {}) {
  const block = document.getElementById('digest-block');
  if (!block) return;
  block.hidden = false;
  block.classList.add('expanded');
  if (opts.persist !== false) {
    try { localStorage.setItem(DIGEST_COLLAPSED_KEY, 'false'); } catch (e) {}
  }
}

function collapseDigest() {
  const block = document.getElementById('digest-block');
  if (!block) return;
  block.classList.remove('expanded');
  try { localStorage.setItem(DIGEST_COLLAPSED_KEY, 'true'); } catch (e) {}
}

function showDigestBeacon() {
  const block = document.getElementById('digest-block');
  const scrim = document.getElementById('digest-scrim');
  if (!block || !scrim) return;
  block.hidden = false;
  block.classList.remove('beacon-leaving');
  block.classList.add('beacon');
  scrim.classList.add('open');
  document.body.classList.add('beacon-open');
  document.addEventListener('keydown', beaconEscHandler);
  // Запоминаем, что этот дайджест уже показан как beacon — чтобы при
  // следующих заходах он шёл по обычному пути (свёрнутый блок).
  if (currentDigestGeneratedAt) {
    try { localStorage.setItem(DIGEST_LAST_SEEN_KEY, currentDigestGeneratedAt); } catch (e) {}
  }
}

function closeDigestBeacon(opts = {}) {
  // На десктопе после закрытия beacon оставляем блок раскрытым — главный
  // контент не должен прятаться за лишний клик. На мобиле сворачиваем,
  // чтобы экран не съедало длинным дайджестом.
  const isDesktop = window.matchMedia('(min-width: 1024px)').matches;
  const { keepExpanded = isDesktop } = opts;
  const block = document.getElementById('digest-block');
  const scrim = document.getElementById('digest-scrim');
  if (!block || !scrim) return;
  if (!block.classList.contains('beacon')) return;
  block.classList.add('beacon-leaving');
  scrim.classList.remove('open');
  document.removeEventListener('keydown', beaconEscHandler);
  setTimeout(() => {
    block.classList.remove('beacon', 'beacon-leaving');
    document.body.classList.remove('beacon-open');
    if (keepExpanded) {
      expandDigest({ persist: false });
    } else {
      collapseDigest();
    }
    // Фоновое обновление, отложенное на время открытого beacon'а.
    applyPendingDataRefresh();
  }, 220);
}

function beaconEscHandler(e) {
  if (e.key === 'Escape') closeDigestBeacon();
}

window.toggleDigest = toggleDigest;
window.closeDigestBeacon = closeDigestBeacon;
window.addEventListener('DOMContentLoaded', loadLastDigest);
window.addEventListener('pageshow', event => {
  if (event.persisted) refreshDigestIfDue();
});
