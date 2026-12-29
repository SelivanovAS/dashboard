import {lstatSync} from 'node:fs';
import worker from '../cloudflare-worker/worker.js';
import { cleanupProfiles } from '../cloudflare-worker/profile_lifecycle.js';
import { Store, hash, REGIONS } from './store.mjs';
import { DataIndex } from './data-index.mjs';
import { readGatewayImportBody } from '../cloudflare-worker/import_gateway.js';
import {mapRole, regional} from './regional.mjs';
import {BRIDGE_HEADER} from './bridge-contract.mjs';
import {DispatchQueue} from './dispatch-queue.mjs';

const createPaths = new Set(['/admin/import-dump','/admin/add-case','/admin/writ-waiver','/admin/dispatch']);
let instanceCreated = false;

export function validateConfig(c) {
  if (!REGIONS.includes(c.region) || !['isolated','production'].includes(c.mode) ||
      c.executor !== 'legacy-vps' || typeof c.executionEnabled !== 'boolean' || c.publicationRoot !== undefined)
    throw Error('Ожидается существующий исполнитель VPS');
  const cfg = regional(c.region);
  const canonical = cfg.origin;
  if (c.mode === 'production') {
    if (c.database !== cfg.root + '/state/state.sqlite' || c.dataIndex !== cfg.root + '/state/api-index.json'
        || c.port !== cfg.port || typeof c.secrets?.BRIDGE_SECRET !== 'string' || c.secrets.BRIDGE_SECRET.length < 32
        || c.vars?.GH_REPO !== cfg.repo || c.vars.CASES_DATA_URL !== cfg.cases
        || c.vars.IMPORT_GATEWAY_ORIGIN !== cfg.gateway ||
        c.allowedOrigins?.some(v => !['https://selivanovas.github.io','https://delosud.ru'].includes(v)))
      throw Error('Неверные границы рабочего API');
  }
  if (c.publicOrigin !== canonical) throw new Error('Адрес API не соответствует территории');
  if (!Array.isArray(c.allowedOrigins) || !c.allowedOrigins.length || c.allowedOrigins.some(v => {
    try { return new URL(v).origin !== v || new URL(v).protocol !== 'https:'; } catch { return true; }
  })) throw new Error('Нужен явный список HTTPS-origin');
  for (const key of ['database','dataIndex']) if (typeof c[key] !== 'string' || !c[key].startsWith('/')) throw new Error(`Нет пути ${key}`);
  if(c.publicationRoot!==undefined&&(typeof c.publicationRoot!=='string'||!c.publicationRoot.startsWith('/')))throw Error('Неверный каталог публикации');
  if (!Array.isArray(c.allowedCourts) || !c.allowedCourts.length || c.allowedCourts.some(h => !/^[a-z0-9.-]+\.sudrf\.ru$/.test(h))) throw new Error('Нет реестра судов территории');
  if (!c.vars?.CASES_DATA_URL || !c.vars?.GH_REPO || !c.vars?.VAPID_PUBLIC_KEY) throw new Error('Нет региональных настроек');
  if (c.vars.CRON_UTC !== '' || c.vars.IMPORT_EXECUTOR !== 'vps') throw new Error('Недопустимый исполнитель');
  for (const name of ['OWNER_SECRET','OPERATOR_SECRET','PUSH_SECRET','PROGRESS_SECRET']) {
    if (typeof c.secrets?.[name] !== 'string' || c.secrets[name].length < 16) throw new Error(`Отсутствует ${name}`);
  }
  if (new Set(Object.values(c.secrets)).size !== Object.values(c.secrets).length) throw new Error('Секреты ролей должны различаться');
  return c;
}

export function createRuntime(config, { gatewayFetch } = {}) {
  config = structuredClone(config);
  validateConfig(config);
  Object.freeze(config.allowedCourts);
  Object.freeze(config);
  if (instanceCreated) throw new Error('Один региональный API на процесс; создайте отдельный процесс');
  instanceCreated = true;
  if (config.mode==='production') {
    const file=lstatSync(config.database);
    if(!file.isFile()||!file.size||file.nlink!==1||file.mode&0o077)throw Error('Нет закрытой рабочей базы');
  }
  const store = new Store(config.database, config.region);
  const dispatches=new DispatchQueue(store,config.vars.GH_REPO);
  const data = new DataIndex(config.dataIndex, config.region, config.vars.CASES_DATA_URL, worker.buildAliasMap,
    config.mode==='production'?3600000:Infinity);
  const env = Object.freeze({ ...config.vars, ...config.secrets, PUSH_SUBSCRIPTIONS: store.kv,
    ALLOWED_ORIGINS: Object.freeze([...config.allowedOrigins]), API_DATA: data,
    WORKFLOW_DISPATCH:(workflow,inputs)=>dispatches.enqueue(workflow,inputs),
    CRON_UTC: '', IMPORT_EXECUTOR: 'vps',
    IMPORT_GATEWAY_ORIGIN: gatewayFetch ? config.vars.IMPORT_GATEWAY_ORIGIN : '', GATEWAY_FETCH: gatewayFetch,
  });
  const publicHost = new URL(config.publicOrigin).host;
  const respond = (error, status) => Response.json({ ok: false, error }, { status });
  async function fetch(request, direct = false) {
    // direct задаёт только слушатель частного Unix-сокета nginx.
    if (direct && request.headers.has(BRIDGE_HEADER)) return respond('invalid_ingress',400);
    if (config.mode==='production' && !direct && request.headers.get(BRIDGE_HEADER)!==config.secrets.BRIDGE_SECRET)
      return respond('not_found',404);
    const url = new URL(request.url);
    if (url.origin !== config.publicOrigin || (request.headers.get('host') && request.headers.get('host') !== publicHost)) {
      return respond('wrong_host', 421);
    }
    // Никогда не доверяем forwarded-заголовкам из произвольного запроса.
    if (['forwarded','x-forwarded-host','x-forwarded-proto','x-original-url'].some(h => request.headers.has(h))) {
      return respond('untrusted_forwarded_headers', 400);
    }
    if (url.pathname.startsWith('/__sbersud/') || url.searchParams.getAll('secret').length > 1)
      return respond('not_found',404);
    if (direct) {
      const key = url.searchParams.get('secret');
      if (key) url.searchParams.set('secret',mapRole(config,key));
      const bearer = request.headers.get('authorization');
      if (bearer?.startsWith('Bearer ')) request.headers.set('authorization', 'Bearer ' + mapRole(config,bearer.slice(7)));
    }
    if (url.pathname === '/admin/test-push' && !env.VAPID_PRIVATE_KEY) return respond('external_sending_disabled', 503);
    if(config.executionEnabled!==true&&createPaths.has(url.pathname)&&request.method==='POST')return respond('execution_not_enabled',503);
    if (url.pathname.startsWith('/server/')) return respond('not_found', 404);
    let raw = request.method === 'GET' || request.method === 'HEAD' ? null : await request.arrayBuffer();
    let gatewaySha = '';
    if (raw && raw.byteLength > 16 * 1024 * 1024) return respond('body_too_large', 413);
    const copy = () => new Request(url, { method: request.method, headers: request.headers, ...(raw ? { body: raw } : {}) });
    // Network reads must not hold the SQLite writer. All effects and dedup
    // decisions remain in the transaction below, after a second fence check.
    const fenced=await store.transaction(()=>store.kv.get('server:maintenance'));
    if(fenced==='1')return new Response('Service Unavailable',{status:503,headers:{'Retry-After':'60','Cache-Control':'no-store'}});
    if(url.pathname==='/admin/gh-runs'&&request.method==='GET')return worker.fetch(copy(),env);
    let useBodyDedup=true;
    if (request.method==='POST' && raw && createPaths.has(url.pathname)) {
      const secret = url.searchParams.get('secret') || (request.headers.get('authorization') || '').replace(/^Bearer /, '');
      if (![env.OWNER_SECRET,env.OPERATOR_SECRET].includes(secret)) return respond('unauthorized',401);
      let parsed;
      try { parsed = JSON.parse(Buffer.from(raw).toString()); } catch { return respond('bad_json',400); }
      if (!parsed || typeof parsed !== 'object') return respond('bad_json',400);
      if (parsed.__gateway_upload) {
        if (!gatewayFetch || url.pathname !== '/admin/import-dump') return respond('gateway_adapter_not_enabled',503);
        try {
          const loaded = await readGatewayImportBody(parsed, env);
          parsed = loaded.body; gatewaySha = loaded.sha256;
          raw = new TextEncoder().encode(JSON.stringify(parsed)).buffer;
        } catch(e) { return respond('gateway_validation_failed', e.status || 502); }
      }
      const courtHosts = [parsed.court_domain,
        ...(Array.isArray(parsed.items) ? parsed.items.flatMap(item => {
          if (item && typeof item === 'object') return [item.court_domain];
          if (typeof item === 'string' && /^https?:\/\//.test(item)) {
            try { return [new URL(item.replace(/&amp;/g,'&')).hostname]; } catch { return ['invalid']; }
          }
          return [];
        }) : [])].filter(Boolean).map(h => String(h).toLowerCase().replace(/^www\./,'').replace(/^([a-z0-9-]+)\.([a-z0-9]+)\.sudrf\.ru$/, '$1--$2.sudrf.ru'));
      if (courtHosts.some(h => !config.allowedCourts.includes(h))) return respond('court_outside_region',400);
      if (url.pathname === '/admin/dispatch') {
        if (['update_cases.yml','test_digest.yml'].includes(parsed.workflow)) {
          if (secret !== env.OWNER_SECRET) return respond('forbidden',403);
          // A new manual cycle after completion is intentional. Concurrent
          // clicks are already coalesced by the unfinished parse job.
          useBodyDedup=false;
        }
      }
    }
    return store.transaction(async () => {
      if(await store.kv.get('server:maintenance')==='1')return new Response('Service Unavailable',{status:503,headers:{'Retry-After':'60','Cache-Control':'no-store'}});
      await data.pin();
      // Старый отчёт не может самостоятельно объявить новое задание выполненным.
      if (url.pathname === '/import-result' && raw) {
        if (![env.PUSH_SECRET,env.OWNER_SECRET].some(s => request.headers.get('authorization') === `Bearer ${s}`)) return respond('unauthorized',401);
        let body;
        try { body = JSON.parse(Buffer.from(raw).toString()); } catch { return respond('bad_json',400); }
        // Состоянием принятой местной очереди владеет местный исполнитель.
        if (store.db.prepare('SELECT id FROM jobs WHERE body_key=?').get(body.job_key || body.dump_key || '')) {
          return respond('local_job_owner_required',409);
        }
      }
      const idem = request.headers.get('idempotency-key');
      if (idem && !/^[A-Za-z0-9:._-]{8,120}$/.test(idem)) return respond('invalid_idempotency_key',400);
      const digest = hash(Buffer.from(raw || new ArrayBuffer(0)));
      const authScope = hash((url.searchParams.get('secret') || '') + '|' + (request.headers.get('authorization') || ''));
      const key = createPaths.has(url.pathname) && request.method === 'POST' && (idem||useBodyDedup)
        ? hash(`${config.region}|${url.pathname}|${authScope}|${idem || digest}`) : null;
      if (key) {
        const old = store.db.prepare('SELECT * FROM requests WHERE key=? AND expires_at>?').get(key, Date.now());
        if (old) {
          if (old.digest !== digest) return respond('idempotency_conflict',409);
          const saved = JSON.parse(old.response);
          return new Response(saved.body, { status: saved.status, headers: saved.headers });
        }
      }
      let response;
      try { response = await worker.fetch(copy(), env); } catch { return respond('request_failed',500); }
      if (gatewaySha) response.headers.set('X-Import-Gateway-SHA256',gatewaySha);
      if (key && response.ok) {
        const saved = { body: await response.clone().text(), status: response.status, headers: [...response.headers] };
        store.db.prepare('INSERT OR REPLACE INTO requests VALUES (?,?,?,?)')
          .run(key,digest,JSON.stringify(saved),Date.now()+72*3600*1000);
      }
      return response;
    });
  }
  return { store, dispatches, env, fetch,
    cleanup: () => store.transaction(async()=>await store.kv.get('server:maintenance')==='1'?{fenced:true}:cleanupProfiles(env)),
    close: () => store.close(),
  };
}
