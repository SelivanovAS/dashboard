import {createHmac,timingSafeEqual} from 'node:crypto';

export function regional(region) {
  const entries = new Map([
    ['hmao', ['hmao',18181,8784]],
    ['sverdlovsk_yanao', ['ural',18183,8785]],
    ['bashkortostan', ['bashkortostan',18184,8786]],
    ['tyumen', ['tyumen',18185,8787]],
  ]);
  if (!entries.has(region)) throw Error('Неизвестная территория');
  const [short,port,upload] = entries.get(region);
  const repo = 'dashboard' + (short==='hmao'?'':'-'+short);
  return {port,upload,root:'/srv/projects/sbersud/api/'+region,
    origin:'https://api-'+short+'.delosud.ru',gateway:'https://api2-'+short+'.delosud.ru',
    repo:'SelivanovAS/'+repo,cases:'https://selivanovas.github.io/'+repo+'/data/cases.json'};
}

// Для прямого входа по прежним ссылкам. Используется только локальное
// соответствие той же территории. Внутренний ключ никогда не встраивается в HTML.
export const roles = ['OWNER_SECRET','OPERATOR_SECRET','PUSH_SECRET','PROGRESS_SECRET'];
export function verifier(config,role,presented) {
  return createHmac('sha256',config.verificationKey || config.secrets.BRIDGE_SECRET)
    .update(JSON.stringify([config.region,role,presented])).digest();
}
export function mapRole(config,presented) {
  if (!presented || !config.clientKeys) return presented;
  for (const role of roles) {
    const tag = config.clientKeys[role];
    if (typeof tag==='string' && /^[a-f0-9]{64}$/.test(tag) &&
        timingSafeEqual(verifier(config,role,presented),Buffer.from(tag,'hex')))
      return config.secrets[role];
  }
  return presented;
}
