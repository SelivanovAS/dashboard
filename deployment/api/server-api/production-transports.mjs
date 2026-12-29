import {request} from 'node:http';
import {githubRequestAllowed} from './bridge-contract.mjs';
import {regional} from './regional.mjs';

// У сервера API нет токена GitHub, сетевой доступ ограничен своим сокетом.
export function githubRequest(region,job) {
  return new Promise((resolve,reject)=>{
    const r=request({socketPath:'/run/sbersud-github-'+region+'.sock',
      path:'/',method:'POST',agent:false,signal:AbortSignal.timeout(20000)},res=>{
      const chunks=[];
      res.on('data',c=>chunks.push(c));
      res.on('error',reject);
      res.on('end',()=>resolve(new Response(res.statusCode===204?null:Buffer.concat(chunks),{
        status:res.statusCode,headers:{'content-type':'application/json'}})));
    });
    r.on('error',reject);
    r.end(JSON.stringify(job));
  });
}

export function productionTransports(config,nativeFetch,broker=githubRequest){
  const cfg=regional(config.region);
  const github=async(url,options={})=>{
    const method=options.method||'GET';
    if(config.vars.GH_REPO!==cfg.repo || !githubRequestAllowed(url,method,options.body,cfg.repo))
      throw Error('Недопустимая операция GitHub');
    if(method==='POST'&&config.executionEnabled!==true)throw Error('Запуск выключен');
    return broker(config.region,{url:String(url),method,body:options.body});
  };
  const gateway=async(url,options={})=>{
    const u=new URL(url);
    if(u.origin!==cfg.gateway||!/^\/_gateway-upload\/[0-9a-f-]{36}$/.test(u.pathname)
      ||u.username||u.password||u.hash||u.search||options.method!=='GET')throw Error('Чужой шлюз загрузки');
    // Тот же одноразовый токен, размер и контрольная сумма, без внешнего DNS.
    return nativeFetch('http://127.0.0.1:'+cfg.upload+u.pathname,{...options,
      redirect:'error',signal:AbortSignal.any([options.signal,AbortSignal.timeout(30000)].filter(Boolean))});
  };
  const outbound=async(url,options={})=>{
    const u=new URL(url);
    if(u.origin==='https://api.github.com')return github(url,options);
    if(!config.secrets?.VAPID_PRIVATE_KEY || options.method!=='POST' || options.body!=null ||
        !options.headers?.Authorization?.startsWith('vapid t=') ||
        u.protocol!=='https:' || u.username || u.password || u.port || u.hash ||
        !/^(fcm\.googleapis\.com|web\.push\.apple\.com|updates\.push\.services\.mozilla\.com|[a-z0-9-]+\.notify\.windows\.com)$/.test(u.hostname))
      throw Error('Недопустимый адрес push');
    return nativeFetch(u.href,{...options,redirect:'error',signal:AbortSignal.timeout(8000)});
  };
  return {github,gateway,outbound};
}
