'use strict';

// ISMAILOV OXIDE WORLD SERVER v2
// Backward-compatible with the V3 client message protocol. This is a new,
// standalone deployment; it does not depend on the old Render service/repo.

const http = require('node:http');
const fs = require('node:fs');
const path = require('node:path');
const crypto = require('node:crypto');
const WebSocket = require('ws');

const PORT = intEnv('PORT', 8080, 1, 65535);
const MAX_PLAYERS = intEnv('MAX_PLAYERS', 32, 2, 64);
const MAX_BUILDS = intEnv('MAX_BUILDS', 1500, 100, 5000);
const MAX_PER_IP = intEnv('MAX_PER_IP', 4, 1, 16);
const MAX_MESSAGES_PER_SECOND = Math.max(90, intEnv('MAX_MESSAGES_PER_SECOND', 90, 10, 200));
const DATA_DIR = path.resolve(process.env.DATA_DIR || path.join(__dirname, 'data'));
const BASE_FILE = path.resolve(process.env.DATA_FILE || path.join(DATA_DIR, 'world.json'));
const ALLOWED_ORIGINS = (process.env.ALLOWED_ORIGINS || '*').split(',').map(s => s.trim()).filter(Boolean);
const BUILD_HP = [600, 1500, 3500];
const BUILD_TYPES = new Set(['found', 'wall', 'frame', 'door', 'floor', 'stair']);
const WEAPONS = new Set(['ak', 'smg', 'pistol', 'sniper', 'bow', 'rpg', 'pickaxe', 'hammer', 'torch']);
const GEAR = { vest: new Set(['mvk', 'vest']), helmet: new Set(['helmet']), legs: new Set(['pantsArmor']), boots: new Set(['boots']) };

function intEnv(name, fallback, min, max) {
  const n = Number(process.env[name] ?? fallback);
  return Number.isInteger(n) ? Math.max(min, Math.min(max, n)) : fallback;
}
function clamp(n, min, max) { return Math.max(min, Math.min(max, n)); }
function finite(n, min, max) { return Number.isFinite(n) && n >= min && n <= max; }
function cleanGear(g) {
  g = g && typeof g === 'object' ? g : {};
  return {
    vest: GEAR.vest.has(g.vest) ? g.vest : null,
    helmet: GEAR.helmet.has(g.helmet) ? g.helmet : null,
    legs: GEAR.legs.has(g.legs) ? g.legs : null,
    boots: GEAR.boots.has(g.boots) ? g.boots : null
  };
}
function safeJson(raw) {
  try { return JSON.parse(raw.toString()); } catch { return null; }
}

const ROOMS = 10;
// 10 минут день, 5 минут ночь; дождь последние 3 минуты каждых 20
const envNow = () => { const n = Date.now(); return { t: 'env', day: n % 900000 < 600000 ? 1 : 0, rain: n % 1200000 > 1020000 ? 1 : 0 }; };
const ipCounts = new Map();
let shuttingDown = false;
function makeRoom(n) {
const DATA_FILE = n === 1 ? BASE_FILE : BASE_FILE + '.room' + n;
const players = new Map();             // ws -> authoritative player state
const builds = new Map();              // stable client-compatible ID -> build
const boxes = new Map();
function getBox(id, now) {
  let box = boxes.get(id);
  if (!box || (box.items.every((x) => !x) && now - box.t > 300000)) {
    const loot = [['wood', 60], ['stone', 50], ['metal', 30], ['scrap', 15], ['ammo', 30], ['med', 2], ['rocket', 1], ['arrow', 10]];
    const items = Array(12).fill(null);
    for (let i = 0; i < 5; i++) { const [name, max] = loot[Math.random() * loot.length | 0]; items[i] = [name, 1 + (Math.random() * max | 0)]; }
    box = { items, t: now };
    boxes.set(id, box);
  }
  return box;
}
let nextPlayerId = 1;
let saveQueued = false;

function loadWorld() {
  try {
    const parsed = JSON.parse(fs.readFileSync(DATA_FILE, 'utf8'));
    const list = Array.isArray(parsed) ? parsed : parsed.builds;
    if (!Array.isArray(list)) return;
    for (const b of list.slice(0, MAX_BUILDS)) {
      if (!b || !BUILD_TYPES.has(b.k) || typeof b.id !== 'string') continue;
      if (![b.x, b.y, b.z, b.r].every(Number.isFinite)) continue;
      builds.set(b.id, {
        k: b.k, x: clamp(b.x, -220, 220), y: clamp(b.y, -20, 100),
        z: clamp(b.z, -220, 220), r: clamp(b.r, -1000, 1000), id: b.id,
        t: clamp(Number(b.t) || 0, 0, 2), hp: clamp((Number(b.hp) || BUILD_HP[0]) * (parsed.schema === 2 ? 1 : BUILD_HP[clamp(Number(b.t) || 0, 0, 2) | 0] / [150, 350, 700][clamp(Number(b.t) || 0, 0, 2) | 0]), 1, BUILD_HP[2]),
        open: !!b.open, pw: typeof b.pw === 'string' ? b.pw.slice(0, 64) : ''
      });
    }
    console.log(`[world] loaded ${builds.size} building pieces`);
  } catch (e) {
    if (e.code !== 'ENOENT') console.error('[world] load failed:', e.message);
  }
}
function persistWorld() {
  if (!saveQueued) return;
  try {
    fs.mkdirSync(path.dirname(DATA_FILE), { recursive: true });
    const payload = JSON.stringify({ schema: 2, savedAt: new Date().toISOString(), builds: [...builds.values()] });
    const tmp = `${DATA_FILE}.${process.pid}.tmp`;
    fs.writeFileSync(tmp, payload, { mode: 0o600 });
    fs.renameSync(tmp, DATA_FILE);
    saveQueued = false;
  } catch (e) {
    console.error('[world] save failed:', e.message);
  }
}
function markDirty() { saveQueued = true; }
function publicBuild(b) {
  const { pw, ...rest } = b;
  return { ...rest, locked: !!pw };
}

function send(ws, data) {
  if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(data));
}
function broadcast(data, except = null) {
  const encoded = JSON.stringify(data);
  for (const ws of players.keys()) if (ws !== except && ws.readyState === WebSocket.OPEN) ws.send(encoded);
}
function findPlayerById(id) {
  for (const p of players.values()) if (p.id === id) return p;
  return null;
}
function hurtPlayer(shooter, target, base) {
  if (Math.hypot(shooter.x, shooter.z - 24) < 14 || Math.hypot(target.x, target.z - 24) < 14) { for (const [w, p] of players) if (p === shooter) send(w, { t: 'safe' }); return; }
  target.hitAt = Date.now();
  const applied = Math.max(1, Math.round(base * (target.gear.vest ? 0.65 : 1)));
  target.hp = Math.max(0, target.hp - applied);
  const dead = target.hp <= 0;
  if (dead) target.hp = 100;
  broadcast({ t: 'pHit', shooter: shooter.id, target: target.id, damage: applied, hp: target.hp, dead });
}
function leave(ws) {
  const p = players.get(ws);
  if (!p) return;
  players.delete(ws);
  const left = (ipCounts.get(p.ip) || 1) - 1;
  if (left <= 0) ipCounts.delete(p.ip); else ipCounts.set(p.ip, left);
  broadcast({ t: 'left', id: p.id, count: players.size });
}

loadWorld();
// шкаф: раз в минуту берёт дерево/камень/металл за каждый блок рядом; без оплаты блок гниёт
const CUPS = DATA_FILE + '.cups', RES = ['wood', 'stone', 'metal'];
let cups = [];
try { cups = JSON.parse(fs.readFileSync(CUPS, 'utf8')); } catch {}
const saveCups = () => { try { fs.mkdirSync(path.dirname(CUPS), { recursive: true }); fs.writeFileSync(CUPS, JSON.stringify(cups)); } catch (e) { console.error(e.message); } };
setInterval(() => {
  for (const b of [...builds.values()]) {
    const res = RES[b.t] || 'wood';
    const cup = cups.find(q => Math.hypot(q.x - b.x, q.z - b.z) < 15 && q.stock[res] > 0);
    if (cup) { cup.stock[res]--; continue; }
    b.hp -= BUILD_HP[b.t] * 0.01;
    if (b.hp <= 0) { builds.delete(b.id); broadcast({ t: 'del', id: b.id }); } else broadcast({ t: 'hp', id: b.id, hp: b.hp });
    markDirty();
  }
  broadcast({ t: 'cups', l: cups }); saveCups();
}, 60000).unref();
// общий мир: ресурсы и звери
const drops=new Map(),bars=new Map();let nextDrop=1;const world={res:{},mobs:{}};const RESPAWN=300000;let hostId=0;
try{const w=JSON.parse(fs.readFileSync(DATA_FILE+'.world','utf8'));Object.assign(world.res,w.res);Object.assign(world.mobs,w.mobs)}catch(e){}
function saveShared(){try{fs.mkdirSync(path.dirname(DATA_FILE),{recursive:true});fs.writeFileSync(DATA_FILE+'.world',JSON.stringify(world))}catch(e){console.error(e.message)}}
const deadIds=m=>Object.keys(m).filter(k=>m[k].until).map(Number);
function pickHost(){const ids=[...players.values()].map(p=>p.id);const h=ids.length?Math.min(...ids):0;if(h!==hostId){hostId=h;broadcast({t:'host',id:h})}}
function hit(kind,d,by){if(!Number.isInteger(d.id)||d.id<0||d.id>999||!Number.isFinite(d.d)||!Number.isFinite(d.max))return;
  const o=world[kind][d.id]||(world[kind][d.id]={hp:clamp(d.max,1,600),until:0});if(o.until)return;o.hp-=clamp(d.d,1,150);if(kind==='mobs')broadcast({t:'mobHit',id:d.id,by,hp:o.hp});
  if(o.hp<=0){o.until=Date.now()+RESPAWN;broadcast({t:kind+'Die',id:d.id,by});saveShared()}}
setInterval(()=>{pickHost();for(const kind of ['res','mobs'])for(const [id,o] of Object.entries(world[kind]))if(o.until&&Date.now()>o.until){delete world[kind][id];broadcast({t:kind+'Back',id:Number(id)});saveShared()}},1000).unref();
const connect = (ws, req) => {
  const forwarded = req.headers['x-forwarded-for'];
  const ip = String((forwarded ? forwarded.split(',')[0] : req.socket.remoteAddress) || 'unknown').trim();
  if (players.size >= MAX_PLAYERS) { send(ws, { t: 'full', message: 'Сервер заполнен' }); return ws.close(1013, 'Server full'); }
  if ((ipCounts.get(ip) || 0) >= MAX_PER_IP) return ws.close(1008, 'Too many connections');

  const player = {
    id: nextPlayerId++, ip, x: 0, y: 0, z: 24, yaw: 0, pitch: 0, hp: 100,
    weapon: null, gear: cleanGear(null), lastFire: 0, msgWindow: Date.now(), msgCount: 0
  };
  players.set(ws, player);
  ipCounts.set(ip, (ipCounts.get(ip) || 0) + 1);
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });

  send(ws, { t: 'hi', id: player.id, builds: [...builds.values()].map(publicBuild), protocol: 'oxide-v3-compatible' });
  send(ws, { t: 'items', drops: [...drops.values()], bars: [...bars].filter(([, until]) => until > Date.now()).map(([i]) => i) });
  pickHost();
  send(ws, envNow());
  send(ws, { t: 'cups', l: cups });
  send(ws, { t: 'mobHp', l: Object.entries(world.mobs).filter(([, o]) => !o.until).map(([id, o]) => [Number(id), o.hp]) });
  send(ws, { t: 'world', res: deadIds(world.res), mobs: deadIds(world.mobs), host: hostId });
  broadcast({ t: 'joined', id: player.id, count: players.size }, ws);

  ws.on('message', raw => {
    const now = Date.now();
    if (now - player.msgWindow >= 1000) { player.msgWindow = now; player.msgCount = 0; }
    if (++player.msgCount > MAX_MESSAGES_PER_SECOND) return;
    const d = safeJson(raw);
    if (!d || typeof d.t !== 'string') return;

    switch (d.t) {
      case 'res': hit('res',d,player.id); break;
      case 'mob': hit('mobs',d,player.id); break;
      case 'bar': {
        if (!Number.isInteger(d.i) || d.i < 0 || d.i > 99 || bars.get(d.i) > now) return;
        bars.set(d.i, now + 150000);
        broadcast({ t: 'bar', i: d.i, by: player.id });
        break;
      }
      case 'drop': {
        if (!/^[a-z]{1,20}$/i.test(d.id) || !Number.isInteger(d.n) || d.n < 1 || d.n > 1000 || !finite(d.x, -220, 220) || !finite(d.z, -220, 220)) return;
        if (drops.size >= 200) drops.delete(drops.keys().next().value);
        const item = { did: nextDrop++, id: d.id, n: d.n, x: d.x, z: d.z };
        drops.set(item.did, item);
        broadcast({ t: 'drop', ...item });
        break;
      }
      case 'pick': {
        const item = drops.get(d.did);
        if (!item || Math.hypot(item.x - player.x, item.z - player.z) > 8) return;
        drops.delete(d.did);
        broadcast({ t: 'picked', did: d.did, by: player.id });
        break;
      }
      case 'butcher': {
        const o = world.mobs[d.id];
        if (!Number.isInteger(d.id) || !o || !o.until || now - (player.lastCut || 0) < 300) return;
        if (o.left === undefined) o.left = Number.isInteger(d.n) ? clamp(d.n, 1, 10) : 3;
        if (o.left <= 0) return;
        player.lastCut = now; o.left--; saveShared();
        broadcast({ t: 'butch', id: d.id, by: player.id, left: o.left });
        break;
      }
      case 'bite': {
        if (player.id !== hostId || !Number.isFinite(d.d)) return;
        for (const [other, p] of players) if (p.id === d.id) send(other, { t: 'bite', d: clamp(d.d, 1, 20) });
        break;
      }
      case 'mobPos':
        if (player.id === hostId && Array.isArray(d.l) && d.l.length <= 100) for (const [other] of players) if (other !== ws) send(other, { t: 'mobPos', l: d.l });
        break;
      case 'ping':
        send(ws, { t: 'pong', ts: Number.isFinite(d.ts) ? d.ts : now });
        break;
      case 'pos':
        if (![d.x, d.y, d.z, d.yaw].every(Number.isFinite)) return;
        player.x = clamp(d.x, -220, 220); player.y = clamp(d.y, -20, 100);
        player.z = clamp(d.z, -220, 220); player.yaw = clamp(d.yaw, -Math.PI * 8, Math.PI * 8);
        if (Number.isFinite(d.hp) && Date.now() - (player.hitAt || 0) > 600) player.hp = clamp(d.hp, 1, 100);
        player.weapon = typeof d.weapon === 'string' && WEAPONS.has(d.weapon) ? d.weapon : null;
        player.gear = cleanGear(d.gear);
        player.pitch = Number.isFinite(d.pitch) ? clamp(d.pitch, -1.5, 1.5) : 0;
        break;
      case 'act':
        if (!['reload', 'inspect'].includes(d.a) || !WEAPONS.has(d.w) || now - (player.lastAct || 0) < 500) return;
        player.lastAct = now;
        broadcast({ t: 'pAct', id: player.id, a: d.a, w: d.w });
        break;
      case 'box': {
        if (!Number.isInteger(d.id) || d.id < 0 || d.id > 63) return;
        const box = getBox(d.id, now);
        if (d.op === 'take' && Number.isInteger(d.i) && box.items[d.i]) {
          send(ws, { t: 'boxGive', id: d.id, item: box.items[d.i] });
          box.items[d.i] = null;
        } else if (d.op === 'put' && Array.isArray(d.item) && /^[a-z_]{1,20}$/.test(d.item[0]) && Number.isInteger(d.item[1]) && d.item[1] > 0 && d.item[1] <= 1000) {
          const free = box.items.indexOf(null);
          if (free < 0) { send(ws, { t: 'boxGive', id: d.id, item: d.item }); return; }
          box.items[free] = [d.item[0], d.item[1]];
        }
        broadcast({ t: 'box', id: d.id, items: box.items });
        break;
      }
      case 'gear':
        player.gear = cleanGear(d.gear);
        break;
      case 'fire': {
        const damageByWeapon = { ak: 25, smg: 16, pistol: 30, sniper: 110 };
        const weapon = Object.hasOwn(damageByWeapon, d.weapon) ? d.weapon : player.weapon;
        const baseDamage = damageByWeapon[weapon];
        const cooldown = { ak: 105, smg: 72, pistol: 230, sniper: 1050 }[weapon] || 300;
        if (!baseDamage || now - player.lastFire < cooldown) return;
        player.lastFire = now; player.weapon = weapon;
        broadcast({ t: 'pFire', sil: d.sil ? 1 : 0, shooter: player.id, weapon, x: player.x, y: player.y, z: player.z, yaw: player.yaw, at: now });
        const target = findPlayerById(Number(d.target));
        if (!target || target === player) break;
        const dx = target.x - player.x, dz = target.z - player.z;
        const distance = Math.hypot(dx, dz);
        const range = { ak: 90, smg: 70, pistol: 60, sniper: 220 }[weapon] || 0;
        if (distance < 0.5 || distance > range) break;
        const fx = -Math.sin(player.yaw), fz = -Math.cos(player.yaw);
        if (((dx * fx + dz * fz) / distance) < 0.82) break;
        const aimHeight = player.y + 1.65 + Math.tan(player.pitch) * distance - target.y;
        hurtPlayer(player, target, aimHeight > 1.45 && aimHeight < 2.1 ? baseDamage * 1.8 : baseDamage);
        break;
      }
      case 'hello': {
        // Тот же клиент переподключился: убираем его старую «копию».
        if (typeof d.sid !== 'string' || d.sid.length < 8 || d.sid.length > 64) return;
        player.sid = d.sid;
        for (const [other, p] of players) if (other !== ws && p.sid === d.sid) { leave(other); other.terminate(); }
        break;
      }
      case 'arrow': {
        const target = findPlayerById(Number(d.target));
        if (!target || target === player || now - (player.lastArrow || 0) < 500) return;
        if (Math.hypot(target.x - player.x, target.z - player.z) > 80) return;
        player.lastArrow = now;
        const power = Number.isFinite(d.power) ? clamp(d.power, 0, 1) : 0;
        hurtPlayer(player, target, 28 + 52 * power);
        break;
      }
      case 'c4':
        if (![d.x, d.y, d.z].every(Number.isFinite) || now - (player.lastC4 || 0) < 3500 || Math.hypot(d.x - player.x, d.z - player.z) > 10) return;
        player.lastC4 = now;
        broadcast({ t: 'pC4', x: d.x, y: d.y, z: d.z }, ws);
        break;
      case 'sfx':
        if (!['chop', 'mine'].includes(d.k) || !finite(d.x, -220, 220) || !finite(d.z, -220, 220) || now - (player.lastSfx || 0) < 300 || Math.hypot(d.x - player.x, d.z - player.z) > 8) return;
        player.lastSfx = now;
        broadcast({ t: 'pSfx', k: d.k, x: d.x, z: d.z }, ws);
        break;
      case 'tcNew':
        if (!finite(d.x, -220, 220) || !finite(d.y, -20, 100) || !finite(d.z, -220, 220) || cups.length >= 100 || Math.hypot(d.x - player.x, d.z - player.z) > 8 || cups.some(q => Math.hypot(q.x - d.x, q.z - d.z) < 15)) return;
        cups.push({ x: d.x, y: d.y, z: d.z, stock: { wood: 0, stone: 0, metal: 0 } }); saveCups(); broadcast({ t: 'cups', l: cups });
        break;
      case 'tcPut': {
        const q = cups[d.i];
        if (!q || !RES.includes(d.res) || !Number.isInteger(d.n) || d.n < 1 || d.n > 1000 || Math.hypot(q.x - player.x, q.z - player.z) > 6) return;
        q.stock[d.res] += d.n; saveCups(); broadcast({ t: 'cups', l: cups });
        break;
      }
      case 'boom': {
        if (![d.x, d.y, d.z].every(Number.isFinite) || now - (player.lastBoom || 0) < 650) return;
        if (Math.hypot(d.x - player.x, d.z - player.z) > 140) return;
        player.lastBoom = now;
        broadcast({ t: 'pBoom', shooter: player.id, x: d.x, y: d.y, z: d.z }, ws);
        for (const target of players.values()) {
          const dist = Math.hypot(target.x - d.x, target.y + 1 - d.y, target.z - d.z);
          if (target !== player && dist < 5.5) hurtPlayer(player, target, 90 * (1 - dist / 6));
        }
        break;
      }
      case 'build': {
        const b = d.p;
        if (!b || !BUILD_TYPES.has(b.k)) return;
        if (![b.x, b.y, b.z, b.r].every(Number.isFinite)) return;
        if (!finite(b.x, -220, 220) || !finite(b.y, -20, 100) || !finite(b.z, -220, 220) || !finite(b.r, -1000, 1000)) return;
        const id = [b.k, b.x.toFixed(2), b.y.toFixed(2), b.z.toFixed(2), b.r].join('|');
        if (builds.has(id) || builds.size >= MAX_BUILDS) return;
        const item = { k: b.k, x: b.x, y: b.y, z: b.z, r: b.r, id, t: 0, hp: BUILD_HP[0], open: false, pw: '' };
        builds.set(id, item); markDirty(); broadcast({ t: 'build', p: publicBuild(item) });
        break;
      }
      case 'dmg': {
        const b = builds.get(String(d.id));
        if (!b || !Number.isFinite(d.d)) return;
        b.hp -= clamp(d.d, 0, 500); // клиент уже ослабил урон по двери
        if (b.hp <= 0) { builds.delete(b.id); broadcast({ t: 'del', id: b.id }); }
        else broadcast({ t: 'hp', id: b.id, hp: b.hp });
        markDirty();
        break;
      }
      case 'upg': {
        const b = builds.get(String(d.id));
        if (!b || b.t >= 2) return;
        b.t++; b.hp = BUILD_HP[b.t]; markDirty();
        broadcast({ t: 'upg', id: b.id, tier: b.t, hp: b.hp });
        break;
      }
      case 'rm': {
        const b = builds.get(String(d.id));
        if (!b) return;
        builds.delete(b.id); markDirty(); broadcast({ t: 'del', id: b.id });
        break;
      }
      case 'door': {
        const b = builds.get(String(d.id));
        if (!b || b.k !== 'door') return;
        const wantOpen = !!d.open;
        if (wantOpen && b.pw && String(d.pw || '') !== b.pw) { send(ws, { t: 'denied', id: b.id }); return; }
        b.open = wantOpen; markDirty(); broadcast({ t: 'door', id: b.id, open: b.open });
        break;
      }
      case 'lock': {
        const b = builds.get(String(d.id));
        if (!b || b.k !== 'door') return;
        const current = String(d.cur || '').slice(0, 64), next = String(d.pw || '').slice(0, 64);
        if (b.pw && current !== b.pw) { send(ws, { t: 'denied', id: b.id }); return; }
        b.pw = next; markDirty(); broadcast({ t: 'lockst', id: b.id, locked: !!b.pw });
        break;
      }
      case 'chat': {
        if (typeof d.text !== 'string') return;
        const text = d.text.trim().replace(/[\u0000-\u001f\u007f]/g, '').slice(0, 180);
        if (text) broadcast({ t: 'chat', id: player.id, text, at: now });
        break;
      }
      default:
        // Unknown messages are ignored for forward compatibility.
        break;
    }
  });
  ws.on('close', () => leave(ws));
  ws.on('error', () => leave(ws));
};
const stateTick = setInterval(() => {
  if (!players.size) return;
  broadcast({ t: 'pl', ts: Date.now(), l: [...players.values()].map(({ id, x, y, z, yaw, pitch, weapon, gear, hp }) => ({ id, x, y, z, yaw, pitch, weapon, gear, hp })) });
}, 50);
const saveTick = setInterval(persistWorld, 5000);
setInterval(() => broadcast(envNow()), 5000).unref();

return { players, connect, save() { saveQueued = true; persistWorld(); saveShared(); } };
}
const rooms = Array.from({ length: ROOMS }, (_, i) => makeRoom(i + 1));
const server = http.createServer((req, res) => {
  const origin = req.headers.origin || '';
  const allowOrigin = ALLOWED_ORIGINS.includes('*') ? '*' : (ALLOWED_ORIGINS.includes(origin) ? origin : 'null');
  res.setHeader('Access-Control-Allow-Origin', allowOrigin);
  res.setHeader('Cache-Control', 'no-store');
  if (req.method === 'OPTIONS') {
    res.writeHead(204, { 'Access-Control-Allow-Methods': 'GET, OPTIONS', 'Access-Control-Allow-Headers': 'Content-Type' });
    return res.end();
  }
  const pathname = new URL(req.url, 'http://localhost').pathname;
  if (req.method === 'GET' && pathname === '/servers') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    return res.end(JSON.stringify(rooms.map(r => r.players.size)));
  }
  if (req.method === 'GET' && (pathname === '/health' || pathname === '/ready')) {
    const body = {
      service: 'ISMAILOV OXIDE World Server', version: '2.2.0', status: 'ok',
      players: rooms.reduce((n, r) => n + r.players.size, 0), maxPlayers: MAX_PLAYERS * ROOMS, rooms: ROOMS,
      uptimeSeconds: Math.floor(process.uptime()), protocol: 'oxide-v3-compatible'
    };
    res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
    return res.end(JSON.stringify(body));
  }
  res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('Not found');
});

const wss = new WebSocket.Server({
  server, maxPayload: 8192, perMessageDeflate: false,
  verifyClient: ({ origin }, done) => {
    if (ALLOWED_ORIGINS.includes('*') || !origin || ALLOWED_ORIGINS.includes(origin)) return done(true);
    return done(false, 403, 'Origin not allowed');
  }
});

wss.on('connection', (ws, req) => {
  const n = Number(new URL(req.url, 'http://localhost').searchParams.get('s')) || 1;
  (rooms[n - 1] || rooms[0]).connect(ws, req);
});
const heartbeat = setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) { ws.terminate(); continue; }
    ws.isAlive = false;
    try { ws.ping(); } catch { ws.terminate(); }
  }
}, 25000);
server.listen(PORT, '0.0.0.0', () => console.log(`[oxide] world server v2 listening on ${PORT}; max players ${MAX_PLAYERS}`));
function shutdown() {
  if (shuttingDown) return;
  shuttingDown = true;
  clearInterval(heartbeat);
  rooms.forEach(r => r.save());
  for (const ws of wss.clients) ws.close(1001, 'Server shutdown');
  server.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 3000).unref();
}
process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);
