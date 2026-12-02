import assert from 'node:assert/strict';
import { randomBytes, randomUUID } from 'node:crypto';
import dc from 'node:diagnostics_channel';
import { execFileSync } from 'node:child_process';
import { writeFile } from 'node:fs/promises';
import os from 'node:os';
import { setTimeout as sleep } from 'node:timers/promises';
import { RestateContainer, RestateTestEnvironment } from '@restatedev/restate-sdk-testcontainers';
import { createRestateWorld, createSessionService, createStreamService, createDeliveryService } from '../dist/index.js';

const output = process.argv[2] || 'bench/results.json';
const clock = () => performance.now();
const readers = 2;
const config = {store:'bench', sessionName:'BenchSessions', streamName:'BenchStreams', deliveryName:'BenchDelivery'};
const labels = new Map();
const metrics = ({name,value}) => {
  const m = labels.get(name) ?? {samples:0,sum:0}; m.samples++; m.sum += value; labels.set(name,m);
};
const docker = (...args) => execFileSync('docker',args,{encoding:'utf8'}).trim();
const name = 'fx-bench-' + randomUUID();
const stats = values => {
  const sorted = [...values].sort((a,b)=>a-b);
  const percentile = p => +sorted[Math.ceil(p*sorted.length)-1].toFixed(2);
  return {n:values.length,p50:percentile(.50),p95:percentile(.95)};
};
const wakes = new Map();
const env = await RestateTestEnvironment.start({storage:'disk',
  container:()=>new RestateContainer('1.7.9').withName(name), services:[
    createSessionService(config.sessionName,config.store,config.deliveryName),createStreamService(config.streamName,config.store),
    createDeliveryService(config.deliveryName,config.store,async request=>{
      const {message} = await request.json(); wakes.get(message.runId)?.resolve(clock()); return new Response(null,{status:204});
    },{metrics})]});
const connection = {url:env.baseUrl()};
const world = createRestateWorld(connection,{...config,metrics});
let ingress;
const counters = {
  create: () => { ingress.invocations++; },
  bodyChunkSent: chunk => { ingress.requestBytes += chunk.length; },
  bodyChunkReceived: chunk => { ingress.responseBytes += chunk.length; },
};
for (const [channel,record] of Object.entries(counters)) {
  dc.subscribe('undici:request:'+channel,({request,chunk})=>{if(ingress && String(request.origin)===connection.url) record(chunk);});
}
const dataDirBytes = () => Number(docker('exec',name,'du','-sk','/restate-data').split(/\s/)[0])*1024;
const serverHighWater = () => Number(docker('exec',name,'awk','/^VmHWM:/{print $2}','/proc/1/status'))*1024;
const payloads = {small:{eventBytes:256,chunkBytes:256,rounds:3},large:{eventBytes:288*1024,chunkBytes:64*1024,rounds:4}};
async function measure(size, concurrency){
  const {eventBytes,chunkBytes,rounds} = payloads[size];
  const ids = Array.from({length:concurrency},()=> 'wrun_'+randomUUID().replaceAll('-',''));
  const chunks = Array.from({length:rounds},()=>randomBytes(chunkBytes));
  const appends=[], queues=[], wakeLatency=[], ttfc=[], lag=[], submissions=[], ackTimes=[];
  const started=clock(), diskBefore=dataDirBytes(), rssStart=process.memoryUsage.rss();
  let rssPeak=rssStart;
  const sample=setInterval(()=>{rssPeak=Math.max(rssPeak,process.memoryUsage.rss());},50);
  labels.clear(); ingress={invocations:0,requestBytes:0,responseBytes:0};
  try {
    await Promise.all(ids.map(async runId=>{
      await world.events.create(runId,{eventType:'run_created',eventData:{deploymentId:'bench',workflowName:'libfx/session',input:Buffer.from('{}')}});
      for(let i=0;i<rounds;i++){
        const event={eventType:'step_created',correlationId:'step_'+i,eventData:{stepName:'fx.log',input:Buffer.from(JSON.stringify({k:'failed',detail:randomBytes(Math.ceil(eventBytes/2)).toString('hex')}))}};
        let start=clock(); await world.events.create(runId,event); appends.push(clock()-start);
        const requestId='q'+i;
        const wake=Promise.withResolvers(); wakes.set(runId,wake);
        start=clock(); await world.queue('__libfx_wkf_workflow_session',{runId,requestId,input:{sessionId:runId,type:'prompt',messageId:requestId,agent:'bench',store:config.store}},{idempotencyKey:runId+requestId});
        queues.push(clock()-start); wakeLatency.push((await wake.promise)-start); wakes.delete(runId);
      }
    }));
    const readSet = async (runId,live) => {
      const session=ids.indexOf(runId), opened=clock(); let i=0;
      for await(const bytes of await world.streams.get(runId,'ui')){
        const now=clock(); assert.deepEqual(Buffer.from(bytes),chunks[i]);
        if(live){if(!i) ttfc.push(now-opened); lag.push({session,i,now});}
        i++;
      }
      assert.equal(i,rounds);
    };
    const live = ids.flatMap(id=>Array.from({length:readers},()=>readSet(id,true)));
    await Promise.all([...live,...ids.map(async (id,s)=>{
      submissions[s]=[]; ackTimes[s]=[];
      await sleep(30); // let pending reads poll the initially empty stream
      for(const [i,c] of chunks.entries()){
        submissions[s][i]=clock(); await world.streams.write(id,'ui',c); ackTimes[s][i]=clock();
      }
      await world.streams.close(id,'ui');
    })]);
    const reconnect=clock();
    await Promise.all(ids.flatMap(id=>Array.from({length:readers},()=>readSet(id,false))));
    const replaySeconds=(clock()-reconnect)/1000;
    const elapsed=(clock()-started)/1000;
    assert.ok(ingress.invocations>0 && ingress.requestBytes>0 && ingress.responseBytes>0,'Node with undici body chunk diagnostics required');
    const diskAfter=dataDirBytes();
    return {size,concurrency,readers,rounds,eventBytes,chunkBytes,seconds:elapsed,appendMs:stats(appends),queueAckMs:stats(queues),queueWakeMs:stats(wakeLatency),firstChunkMs:stats(ttfc),
      writeStartToReadMs:stats(lag.map(({session,i,now})=>now-submissions[session][i])),ackToReadMs:stats(lag.map(({session,i,now})=>Math.max(0,now-ackTimes[session][i]))),
      replaySeconds,replayBytes:concurrency*readers*rounds*chunkBytes,replayMiBps:concurrency*readers*rounds*chunkBytes/(1048576*replaySeconds),
      ...ingress,nodeRssStart:rssStart,nodeRssPeak:rssPeak,nodeRssEnd:process.memoryUsage.rss(),serverLifetimePeakRss:serverHighWater(),diskBefore,diskAfter,diskGrowth:diskAfter-diskBefore,adapterMetrics:Object.fromEntries(labels)};
  } finally {clearInterval(sample);ingress=null;}
}
const results={started:new Date().toISOString(),node:process.version,host:`${os.type()} ${os.release()} ${os.arch()}`,docker:docker('info','--format','{{.ServerVersion}} {{.NCPU}} CPUs {{.MemTotal}} bytes'),image:docker('inspect',name,'--format','{{.Image}}'),cases:[]};
try {
  for(const size of ['small','large']) for(const n of [1,10,50]){
    console.info(`Measuring ${size}/${n}`);
    const timer=setTimeout(()=>{console.error('Benchmark watchdog expired');process.exit(124);},600000);
    try {results.cases.push(await measure(size,n));await writeFile(output,JSON.stringify(results,null,2)+'\n');} finally {clearTimeout(timer);}
  }
} finally {await world.close();await env.stop();}
