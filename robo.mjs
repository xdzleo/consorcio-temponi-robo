// Robô do WhatsApp do Consórcio Temponi (roda na nuvem).
// Fica conectado ao número do robô (como um "WhatsApp Web") e, quando alguém pede o código no site,
// manda o código de acesso daquele celular para o WhatsApp do próprio celular.
// Tudo é controlado pelo app: o organizador digita o número do robô e o app mostra o código de pareamento.
// A sessão do WhatsApp fica guardada no Firestore, então o servidor pode reiniciar sem desconectar.
//
// Variáveis de ambiente: ROBO_EMAIL, ROBO_SENHA (conta do robô no Firebase), PORT (servidor web).
// TESTE=1 -> usa o emulador do Firebase e só mostra as mensagens (não conecta no WhatsApp).
import makeWASocket, { DisconnectReason, fetchLatestBaileysVersion, Browsers, initAuthCreds, BufferJSON, proto, makeCacheableSignalKeyStore } from '@whiskeysockets/baileys';
import pino from 'pino';
import http from 'node:http';
import { initializeApp } from 'firebase/app';
import { getAuth, signInWithEmailAndPassword, connectAuthEmulator } from 'firebase/auth';
import { getFirestore, connectFirestoreEmulator, collection, onSnapshot, doc, getDoc, getDocs, deleteDoc, setDoc, writeBatch } from 'firebase/firestore';

const TESTE = process.env.TESTE === '1';
const FB = { apiKey: 'AIzaSyCnCu0APmI9ZQFVCrx_JnzD_qNXjYYKnPM', authDomain: 'consorcio-temponi.firebaseapp.com', projectId: 'consorcio-temponi' };

// limits that keep the number from looking like spam (and stop someone from flooding a person)
const POR_NUMERO_SEG = 60;      // 1 code per number per minute
const POR_NUMERO_DIA = 6;       // and at most 6 per day
const POR_HORA = 40;            // the robot sends at most 40 codes per hour overall
const VALIDADE_PEDIDO_MIN = 10; // requests older than this are ignored

const log = (...a) => console.log(new Date().toISOString().slice(11, 19), ...a);
const espera = ms => new Promise(r => setTimeout(r, ms));

/* ---------- Firebase ---------- */
const app = initializeApp(FB);
const auth = getAuth(app);
const db = getFirestore(app);
if (TESTE) { connectAuthEmulator(auth, 'http://127.0.0.1:9099', { disableWarnings: true }); connectFirestoreEmulator(db, '127.0.0.1', 8080); }
await signInWithEmailAndPassword(auth, process.env.ROBO_EMAIL, process.env.ROBO_SENHA);
log('Conectado ao banco do Consórcio Temponi.');

/* ---------- robot status, shown to the organizer in the app ---------- */
const status = { em: 0, whatsapp: false, estado: 'iniciando', numero: '', parear: '', parearEm: 0 };
function batida(patch) { Object.assign(status, patch || {}, { em: Date.now() }); return setDoc(doc(db, 'robo', 'status'), status).catch(() => {}); }
setInterval(() => batida(), 60e3);

/* ---------- WhatsApp session stored in Firestore ("robo-sessao", robot only) ---------- */
const SES = 'robo-sessao';
const kid = id => id.replace(/\//g, '__');
async function lerS(id) { const d = await getDoc(doc(db, SES, kid(id))); return d.exists() ? JSON.parse(d.data().v, BufferJSON.reviver) : null; }
const gravarS = (id, v) => setDoc(doc(db, SES, kid(id)), { v: JSON.stringify(v, BufferJSON.replacer) });
const apagarS = id => deleteDoc(doc(db, SES, kid(id)));
async function limparSessao() {
  const s = await getDocs(collection(db, SES));
  for (let i = 0; i < s.docs.length; i += 400) { const b = writeBatch(db); s.docs.slice(i, i + 400).forEach(d => b.delete(d.ref)); await b.commit(); }
}
async function sessaoFirestore() {
  const creds = (await lerS('creds')) || initAuthCreds();
  return {
    state: {
      creds,
      keys: {
        get: async (type, ids) => {
          const out = {};
          await Promise.all(ids.map(async id => {
            let v = await lerS(`${type}-${id}`);
            if (type === 'app-state-sync-key' && v) v = proto.Message.AppStateSyncKeyData.fromObject(v);
            out[id] = v;
          }));
          return out;
        },
        set: async data => {
          const t = [];
          for (const c in data) for (const id in data[c]) { const v = data[c][id]; t.push(v ? gravarS(`${c}-${id}`, v) : apagarS(`${c}-${id}`)); }
          await Promise.all(t);
        },
      },
    },
    saveCreds: () => gravarS('creds', creds),
  };
}

/* ---------- WhatsApp connection ---------- */
const silencioso = pino({ level: 'silent' });
let sock = null, online = false, cfg = {}, gen = 0, saindo = false;
async function conectar() {
  if (TESTE) return;
  const my = ++gen;
  if (sock) { try { sock.end(undefined); } catch {} sock = null; }
  online = false;
  const { state, saveCreds } = await sessaoFirestore();
  if (!state.creds.registered && !cfg.numero) { await batida({ whatsapp: false, estado: 'sem-numero', parear: '' }); log('Aguardando o organizador informar o número do robô no app.'); return; }
  const { version } = await fetchLatestBaileysVersion().catch(() => ({ version: undefined }));
  const s = makeWASocket({ version, auth: { creds: state.creds, keys: makeCacheableSignalKeyStore(state.keys, silencioso) }, logger: silencioso,
    browser: Browsers.windows('Chrome'), markOnlineOnConnect: false, syncFullHistory: false, shouldSyncHistoryMessage: () => false });
  sock = s;
  s.ev.on('creds.update', saveCreds);
  let pediu = false;
  s.ev.on('connection.update', async u => {
    if (my !== gen) return;
    if (u.qr && !state.creds.registered && !pediu) {
      pediu = true;
      try {
        const c = await s.requestPairingCode(cfg.numero);
        const bonito = c.match(/.{1,4}/g).join('-');
        log('Código de pareamento gerado.');
        await batida({ whatsapp: false, estado: 'parear', numero: cfg.numero, parear: bonito, parearEm: Date.now() });
      } catch (e) { log('Não consegui gerar o código de pareamento:', e.message); await batida({ estado: 'erro', parear: '' }); }
    }
    if (u.connection === 'open') {
      online = true; log('WhatsApp conectado. Robô pronto para mandar códigos.');
      await batida({ whatsapp: true, estado: 'ligado', numero: (s.user && s.user.id || '').split(/[:@]/)[0], parear: '' });
    }
    if (u.connection === 'close') {
      online = false;
      const code = u.lastDisconnect?.error?.output?.statusCode;
      if (code === DisconnectReason.loggedOut || saindo) {
        saindo = false;
        log('Robô desconectado do WhatsApp. Apagando a sessão.');
        await limparSessao().catch(() => {});
        await batida({ whatsapp: false, estado: 'desconectado', parear: '', numero: '' });
        return;
      }
      await batida({ whatsapp: false, estado: 'reconectando' });
      log('Conexão caiu, reconectando em 5s…'); setTimeout(() => { if (my === gen) conectar().catch(e => log('Erro:', e.message)); }, 5000);
    }
  });
}

/* the organizer controls the robot from the app: robo/config = { numero, pedido (timestamp), sair (timestamp) } */
let ultimoPedido = 0, ultimoSair = 0, primeiro = true;
onSnapshot(doc(db, 'robo', 'config'), async d => {
  const c = d.exists() ? d.data() : {};
  const numero = String(c.numero || '').replace(/\D/g, '');
  const mudouNumero = numero !== cfg.numero;
  cfg = { numero };
  const pedido = +c.pedido || 0, sair = +c.sair || 0;
  if (primeiro) { primeiro = false; ultimoPedido = pedido; ultimoSair = sair; conectar().catch(e => log('Erro:', e.message)); return; }
  if (sair > ultimoSair) {
    ultimoSair = sair; log('O organizador pediu para desconectar o robô.');
    if (online && sock) { saindo = true; try { await sock.logout(); } catch { saindo = false; } }
    else { gen++; try { sock && sock.end(undefined); } catch {} await limparSessao().catch(() => {}); await batida({ whatsapp: false, estado: 'desconectado', parear: '', numero: '' }); }
    return;
  }
  if (pedido > ultimoPedido || (mudouNumero && !online)) { ultimoPedido = pedido; if (!online) conectar().catch(e => log('Erro:', e.message)); }
}, e => log('Erro ao ler a configuração:', e.code || e.message));

/* ---------- sending ---------- */
async function jidDe(n) {
  // números antigos podem estar no WhatsApp sem o 9 na frente
  const cands = ['55' + n]; if (n.length === 11 && n[2] === '9') cands.push('55' + n.slice(0, 2) + n.slice(3));
  for (const c of cands) { try { const [r] = await sock.onWhatsApp(c); if (r && r.exists) return r.jid; } catch {} }
  return null;
}
const msg = cod => `🔐 *Consórcio Temponi*\n\nSeu código de acesso é: *${cod}*\n\nDigite esse código no site junto com o seu celular.\nSe não foi você que pediu, pode ignorar esta mensagem.`;
async function enviar(n, cod) {
  if (TESTE) { log(`[TESTE] para ${n}:`, JSON.stringify(msg(cod))); return true; }
  if (!online) { log('WhatsApp desconectado, não deu para mandar para', n); return false; }
  const jid = await jidDe(n); if (!jid) { log('Este número não tem WhatsApp:', n); return false; }
  await sock.presenceSubscribe(jid).catch(() => {});
  await sock.sendPresenceUpdate('composing', jid).catch(() => {});
  await espera(1200 + Math.random() * 1800);
  await sock.sendPresenceUpdate('paused', jid).catch(() => {});
  await sock.sendMessage(jid, { text: msg(cod) });
  return true;
}

/* ---------- requests ---------- */
const ultimo = new Map(), noDia = new Map(), naHora = [], vistos = new Set();
let fila = Promise.resolve();
function podeMandar(n) {
  const agora = Date.now(), dia = new Date().toDateString();
  while (naHora.length && agora - naHora[0] > 3600e3) naHora.shift();
  if (naHora.length >= POR_HORA) return 'limite por hora';
  if (agora - (ultimo.get(n) || 0) < POR_NUMERO_SEG * 1000) return 'pediu há menos de 1 minuto';
  const d = noDia.get(n); if (d && d.dia === dia && d.qt >= POR_NUMERO_DIA) return 'limite do dia';
  return '';
}
function anotar(n) {
  const agora = Date.now(), dia = new Date().toDateString(), d = noDia.get(n);
  ultimo.set(n, agora); naHora.push(agora); noDia.set(n, d && d.dia === dia ? { dia, qt: d.qt + 1 } : { dia, qt: 1 });
}
async function atender(id, d) {
  const n = String(d.tel || ''), em = d.em && d.em.toMillis ? d.em.toMillis() : 0;
  if (!TESTE && !online) {
    // still connecting (e.g. the server just woke up): keep the request and try again shortly
    if (Date.now() - em < VALIDADE_PEDIDO_MIN * 60e3) { setTimeout(() => { fila = fila.then(() => atender(id, d)); }, 5000); return; }
  }
  await deleteDoc(doc(db, 'pedidos', id)).catch(() => {});
  if (!/^\d{10,11}$/.test(n)) return;
  if (Date.now() - em > VALIDADE_PEDIDO_MIN * 60e3) { log('Pedido antigo ignorado.'); return; }
  const motivo = podeMandar(n); if (motivo) { log(`Pedido ignorado (${motivo}).`); return; }
  const c = await getDoc(doc(db, 'codigos', n));
  const cod = c.exists() ? String(c.data().cod || '') : '';
  if (!/^\d{6}$/.test(cod)) { log('Número sem cadastro, nada enviado.'); return; }
  anotar(n);
  try { if (await enviar(n, cod)) log('Código enviado.'); } catch (e) { log('Falha ao enviar:', e.message); }
}
onSnapshot(collection(db, 'pedidos'), s => {
  for (const ch of s.docChanges()) {
    if (ch.type !== 'added' || vistos.has(ch.doc.id)) continue;
    vistos.add(ch.doc.id);
    const id = ch.doc.id, d = ch.doc.data();
    fila = fila.then(() => atender(id, d)).catch(e => log('Erro:', e.message));
  }
}, e => log('Erro ao ouvir pedidos:', e.code || e.message));

/* ---------- small web server: the host needs it, and pinging it keeps the free server awake ---------- */
http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'application/json', 'Access-Control-Allow-Origin': '*', 'Cache-Control': 'no-store' });
  res.end(JSON.stringify({ ok: true, whatsapp: online, estado: status.estado }));
}).listen(+process.env.PORT || 10000, () => log('Servidor web no ar.'));
const URL_PUBLICA = process.env.RENDER_EXTERNAL_URL;
if (URL_PUBLICA) setInterval(() => { fetch(URL_PUBLICA).catch(() => {}); }, 9 * 60e3);

if (TESTE) { online = true; await batida({ whatsapp: true, estado: 'ligado' }); log('Modo TESTE: sem WhatsApp, as mensagens aparecem aqui.'); }
