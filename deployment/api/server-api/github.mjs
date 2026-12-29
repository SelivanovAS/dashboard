import {createServer} from 'node:http';
import {readFileSync} from 'node:fs';
import {pathToFileURL} from 'node:url';
import {realpathSync} from 'node:fs';
import {githubRequestAllowed} from './bridge-contract.mjs';
import {regional} from './regional.mjs';

export function handler(region,token,transport=fetch) {
  const {repo}=regional(region);
  return async(req,res)=>{
    const done=(status,body)=>{res.writeHead(status,{'Content-Type':'application/json','Cache-Control':'no-store'});res.end(body);};
    try {
      if(req.method!=='POST'||req.url!=='/')return done(404);
      const chunks=[];let size=0;
      for await(const c of req){
        if((size+=c.length)>262144)return done(413);
        chunks.push(c);
      }
      const job=JSON.parse(Buffer.concat(chunks));
      if(typeof job?.url!=='string'||!githubRequestAllowed(job.url,job.method,job.body,repo))return done(403);
      const response=await transport(job.url,{
        method:job.method,redirect:'error',signal:AbortSignal.timeout(17500),
        headers:{Authorization:'Bearer '+token,Accept:'application/vnd.github+json','User-Agent':'sbersud-api/1'},
        ...(job.method==='POST'?{body:job.body}:{})
      });
      if(response.status===204)return done(204);
      done(response.status,Buffer.from(await response.arrayBuffer()));
    } catch { if(!res.headersSent)done(502);else res.destroy(); }
  };
}

if(process.argv[1] && import.meta.url===pathToFileURL(realpathSync(process.argv[1])).href) {
  if(process.env.LISTEN_PID!==String(process.pid)||process.env.LISTEN_FDS!=='1')throw Error('Нужен сокет systemd');
  const token=readFileSync(process.env.CREDENTIALS_DIRECTORY+'/github','utf8').trim();
  if(!token)throw Error('Нет доступа к GitHub');
  createServer(handler(process.argv[2],token)).listen({fd:3});
}
