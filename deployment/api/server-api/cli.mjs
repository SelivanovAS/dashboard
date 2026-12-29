import {createRuntime} from './runtime.mjs';
import {loadConfig} from './server.mjs';
import {productionTransports} from './production-transports.mjs';
const [command,path]=process.argv.slice(2);
if(!['cleanup','dispatch-tick'].includes(command))throw Error('Неизвестная команда API');
const config=await loadConfig(path);
console.log=()=>{};console.warn=()=>{};console.error=()=>{};
const runtime=createRuntime(config);
try {
  const result=command==='cleanup' ? await runtime.cleanup()
    : await runtime.dispatches.tick(productionTransports(config,fetch).github,
       {enabled:config.mode==='production' && config.executionEnabled===true});
  process.stdout.write(JSON.stringify(result)+'\n');
} finally {runtime.close();}
