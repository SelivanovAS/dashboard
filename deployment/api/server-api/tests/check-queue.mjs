import assert from 'node:assert/strict';
import { fixture, names, requester } from './helpers.mjs';
import { createRuntime } from '../runtime.mjs';
import { regional } from '../regional.mjs';

const region = process.argv[2];
assert.ok(Object.hasOwn(names, region));
const {config} = await fixture(region);
config.executor = 'legacy-vps';
config.executionEnabled = true;
config.vars.VPS_DATA_REGION = region;
config.vars.GH_REPO = regional(region).repo;
let calls = 0;
globalThis.fetch = () => {
  calls++;
  throw new Error('Внешняя сеть не нужна для местной очереди');
};
const runtime = createRuntime(config);
try {
  const call = requester(runtime, config);
  const role = 'OWNER_SECRET';
  const body = {items: [{case_id: '2-100/2026', court_domain: 'surggor--hmao.sudrf.ru', reason: 'other'}]};
  const mark = async () => {
    const response = await call('/admin/writ-waiver', {role, body});
    assert.equal(response.status, 200);
    return response.json();
  };
  const {key, executor} = await mark();
  assert.equal(executor, 'vps');
  assert.equal((await mark()).key, key);
  const headers = {authorization: 'Bearer ' + config.secrets.PUSH_SECRET};
  const job_key = 'import:writ:' + key;
  const job = await (await call('/add-case-job?key=' + job_key, {headers})).json();
  assert.equal(job.storage_region, region);
  assert.equal(job.uuid, key);
  const queue = async () =>
    (await (await call('/admin/import-log?include_queue=1&logonly=1', {role})).json()).queue;
  assert.equal((await queue()).length, 1);
  const done = await call('/import-result', {body: {job_key, status: 'done', marked: 1}, headers});
  assert.equal(done.status, 200);
  assert.equal((await queue()).length, 0);
  assert.equal(calls, 0);
  assert.equal(runtime.store.db.prepare('SELECT count(*) n FROM jobs').get().n, 0);
} finally {
  runtime.close();
}
