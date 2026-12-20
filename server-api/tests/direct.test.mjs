import {test} from 'node:test';
import assert from 'node:assert/strict';
import {regional,verifier,mapRole,roles} from '../regional.mjs';
import {productionTransports} from '../production-transports.mjs';
import {createRuntime,validateConfig} from '../runtime.mjs';
import {fixture, names} from './helpers.mjs';

for(const region of Object.keys(names))test(region+': only the regional repository, gateway and role mappings', async () => {
  const cfg=regional(region);
  const {config}=await fixture(region);
  const settings={...config,executor:'legacy-vps',executionEnabled:true,mode:'production',port:cfg.port,
    database:cfg.root+'/state/state.sqlite',dataIndex:cfg.root+'/state/api-index.json',
    vars:{...config.vars,IMPORT_GATEWAY_ORIGIN:cfg.gateway,GH_REPO:cfg.repo},
    secrets:{...config.secrets,BRIDGE_SECRET:'test-only-private-bridge-'+region+'-0123456789'}};
  validateConfig(settings);
  const other=regional(region==='hmao'?'tyumen':'hmao');
  for (const override of [{port:other.port},{vars:{...settings.vars,GH_REPO:other.repo}},
    {vars:{...settings.vars,IMPORT_GATEWAY_ORIGIN:other.gateway}},{publicOrigin:other.origin},
    {database:other.root+'/state/state.sqlite'}])assert.throws(()=>validateConfig({...settings,...override}));
  const hits=[];
  const transport=productionTransports(settings,async (url,opts)=>{hits.push(url);assert.equal(opts.redirect,'error')},
    async (who,job)=>{hits.push(job.url);assert.equal(who,region)});
  const github='https://api.github.com/repos/'+cfg.repo+'/actions/runs?per_page=20';
  await transport.github(github);
  await assert.rejects(transport.github(github.replace(cfg.repo,other.repo+'/foreign')));
  await assert.rejects(transport.github('https://example.org/'));
  const path='/_gateway-upload/'+crypto.randomUUID();
  await transport.gateway(cfg.gateway+path,{method:'GET'});
  await assert.rejects(transport.gateway(other.gateway+path,{method:'GET'}));
  assert.deepEqual(hits,[github,'http://127.0.0.1:'+cfg.upload+path]);
  for (const key of roles) {
    const client='test-external-'+key;
    settings.clientKeys={[key]:verifier(settings,key,client).toString('hex')};
    assert.equal(mapRole(settings,client),settings.secrets[key]);
    assert.notEqual(mapRole({...settings,region:'another'},client),settings.secrets[key]);
    assert.equal(mapRole(settings,'unknown'),'unknown');
  }
});

test('local nginx socket preserves owner and operator links without exposing internal keys',async t=>{
  const {config}=await fixture();
  Object.assign(config,{executor:'legacy-vps',executionEnabled:true});
  config.secrets.BRIDGE_SECRET='private-test-bridge-aaaaaaaaaaaaaaaa';
  config.clientKeys=Object.fromEntries(roles.map(role=>[role,verifier(config,role,'original-'+role).toString('hex')]));
  const runtime=createRuntime(config);
  t.after(()=>runtime.close());
  function query(url,opts) {return runtime.fetch(new Request(config.publicOrigin+url,opts),true)}
  for(const [role,name] of [['OWNER_SECRET','owner'],['OPERATOR_SECRET','operator']]) {
    const response=await query('/admin?secret=original-'+role);
    const html=await response.text();
    assert.equal(response.status,200);
    assert.ok(html.includes('data-role="'+name+'"'));
    assert.ok(!html.includes(config.secrets[role])&&!html.includes('original-'+role));
    assert.equal((await query('/admin/data?secret=original-'+role)).status,role==='OWNER_SECRET'?200:403);
  }
  assert.equal((await query('/admin?secret=original-OWNER_SECRET&secret=invalid')).status,404);
  assert.equal((await query('/admin?secret=original-OWNER_SECRET',{headers:{'x-sbersud-bridge':'fake'}})).status,400);
  assert.equal((await query('/subscriptions',{headers:{authorization:'Bearer original-PUSH_SECRET'}})).status,200);
  assert.equal((await query('/subscriptions',{headers:{authorization:'Bearer original-PROGRESS_SECRET'}})).status,401);
  assert.equal((await query('/admin?secret=wrong')).status,401);
});
