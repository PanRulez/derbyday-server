const {DerbyRoom} = require('./dist/rooms/DerbyRoom.js');
const assert = require('node:assert/strict');
async function race(bot) {
  const room = Object.create(DerbyRoom.prototype);
  const win = bot ? "BOT_1" : "a";
  const players = new Map([win,"b","c","d","e","f"].map((id,i)=>[id,{numero_giocatore:i+1,nickname:id,punti:[21,20,16,12,1,0][i]}]));
  const events=[],chests=[],trophies=[],coins=[];
  const clients = [...players.keys()].filter(id=>id!== "BOT_1").map(sessionId=>({sessionId, send:(name,data)=>events.push({sessionId,name,data})}));
  Object.assign(room,{matchId:"demo",puntiVittoria:21,finishedOrder:[],finishCosmeticsBySid:new Map(),
    sid2pf:new Map(clients.map(c=>[c.sessionId,c.sessionId])),forfeitSids:new Set(),
    matchEarnedCO:new Map([...players].map(([id,p])=>[id,p.punti])),_clearAllTimers(){},_markLeaderboardDirty(){},
    broadcast(name,data){events.push({name,data})},_buildWinnerBadgePayload:async()=>({}),
    _grantChestForFinishEntry:async e=>{if(!e.isBot)chests.push(e.sid)},
    _pfGetRank:async()=>10,_pfApplyRankDelta:async(id,m,d)=>{trophies.push([id,d]);return {delta:d}},
    _pfAddCurrency:async(id,k,n)=>{coins.push([id,n]);return {[k]:n}},disconnect(){}});
  Object.defineProperties(room,{clients:{value:clients},state:{value:{players}}});
  room._registerFinish(win);
  assert.equal(room.matchTerminato,true);
  room._registerFinish(win);
  await new Promise(resolve=>setImmediate(resolve));
  const results=events.filter(e=>e.name==='gara_finita');
  assert.equal(results.length,1);
  assert.equal(results[0].data.classifica.length,6);
  assert.equal(results[0].data.finished_order.length,1);
  assert.deepEqual(trophies,bot?[]:[['a',1]]);
  assert.deepEqual(chests,bot?[]:['a']);
  for (const {sessionId} of clients){
    const row=name=>events.find(e=>e.sessionId===sessionId && e.name===name).data;
    assert.equal(row('coins_awarded').delta,players.get(sessionId).punti);
    assert.equal(row('rank_sync').delta,Number(sessionId===win));
  }
  console.log('OK winner',win);
}
race(false).then(()=>race(true)).then(()=>process.exit(0)).catch(e=>{console.error(e);process.exit(1)})
