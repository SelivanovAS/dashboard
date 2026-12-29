import {test} from 'node:test';
import assert from 'node:assert/strict';
import {fixture,requester} from './helpers.mjs';
import {createRuntime,validateConfig} from '../runtime.mjs';

test('existing executor retains its queue/result contract and publication, with no second local writer',async t=>{
 const f=await fixture();f.config.executor='legacy-vps';f.config.executionEnabled=true;
 const runtime=createRuntime(f.config),call=requester(runtime,f.config);
 const old=globalThis.fetch,dispatches=[];
 globalThis.fetch=async(url,options)=>{dispatches.push({url,body:JSON.parse(options.body)});return new Response(null,{status:204});};
 t.after(()=>{globalThis.fetch=old;runtime.close();});
 const accepted=await (await call('/admin/add-case',{role:'OPERATOR_SECRET',body:{court_domain:'surggor--hmao.sudrf.ru',items:['2-432/2026']}})).json();
 assert.equal(accepted.ok,true);assert.equal(runtime.store.db.prepare('SELECT count(*) AS n FROM jobs').get().n,0);
 const queue=await (await call('/admin/import-log?include_queue=1',{role:'OPERATOR_SECRET'})).json();
 assert.ok(queue.queue.some(j=>j.uuid===accepted.key));
 const result=await call('/import-result',{headers:{authorization:'Bearer '+f.config.secrets.PUSH_SECRET},
  body:{job_key:'import:case:'+accepted.key,status:'done',source:'vps',attempt_id:'test-published-commit',added:1}});
 assert.equal(result.status,200);
 assert.ok(!(await (await call('/admin/import-log?include_queue=1',{role:'OPERATOR_SECRET'})).json()).queue.some(j=>j.uuid===accepted.key));
 assert.equal((await call('/admin/dispatch',{role:'OWNER_SECRET',body:{workflow:'update_cases.yml',inputs:{smart_skip:'true'}}})).status,200);
 assert.equal(dispatches.length,0); // HTTP acceptance committed without external dispatch.
 assert.equal((await runtime.dispatches.tick(globalThis.fetch,{enabled:true})).state,'accepted');
 assert.equal(dispatches.length,1);assert.ok(dispatches[0].url.endsWith('/update_cases.yml/dispatches'));
 await call('/admin/dispatch',{role:'OWNER_SECRET',body:{workflow:'update_cases.yml',inputs:{smart_skip:'true'}}});
 assert.equal((await runtime.dispatches.tick(async()=>{throw Error('lost reply');},{enabled:true})).state,'uncertain');
 assert.equal(await runtime.dispatches.tick(()=>{throw Error('must not repeat');},{enabled:true}),null);
 const repeated=await call('/admin/dispatch',{role:'OWNER_SECRET',body:{workflow:'update_cases.yml',inputs:{smart_skip:'true'}}});
 assert.equal(repeated.status,500);assert.match((await repeated.json()).error,/не подтверждён/);
 const production={...f.config,mode:'production',region:'hmao',port:18181,vars:{...f.config.vars,GH_REPO:'SelivanovAS/dashboard',IMPORT_GATEWAY_ORIGIN:'https://api2-hmao.delosud.ru'},
  database:'/srv/projects/sbersud/api/hmao/state/state.sqlite',dataIndex:'/srv/projects/sbersud/api/hmao/state/api-index.json',secrets:{...f.config.secrets,BRIDGE_SECRET:'synthetic-bridge-secret-32-characters'}};
 assert.doesNotThrow(()=>validateConfig(production));
 assert.throws(()=>validateConfig({...production,database:'/opt/court-monitor/state.sqlite'}),/границы/);
});
