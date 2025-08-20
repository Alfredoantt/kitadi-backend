// KITADI — Backend API (Node.js + Express)
// ------------------------------------------------------------
// Este ficheiro agrega os principais artefactos do backend
// (package.json, .env.example, schema SQL e código fonte)
// para copiar/colar rapidamente. Recomenda-se separar em ficheiros.

/*
=========================== package.json ===========================
{
  "name": "kitadi-api",
  "version": "1.0.0",
  "type": "module",
  "main": "src/app.js",
  "scripts": {
    "dev": "node --watch src/app.js",
    "start": "node src/app.js"
  },
  "dependencies": {
    "cors": "^2.8.5",
    "express": "^4.19.2",
    "node-fetch": "^3.3.2",
    "pg": "^8.11.5"
  }
}
=========================== .env.example ===========================
PORT=8080
DATABASE_URL=postgresql://user:pass@localhost:5432/kitadi

# WhatsApp Cloud API
WA_PHONE_ID=YOUR_PHONE_NUMBER_ID
WA_TOKEN=EAAB...YOUR_TOKEN

# EMIS/Multicaixa (ajuste para teu ambiente)
EMIS_MERCHANT_ID=XXXX
EMIS_API_KEY=XXXX
EMIS_BASE_URL=https://api.emis.ao
EMIS_IFRAME_BASE=https://pay.emis.ao/checkout/

# Base pública do teu backend (para webhooks)
PUBLIC_BASE_URL=https://api.seudominio.ao
WEBHOOK_SECRET=whsec_123

=========================== schema.sql =============================
-- Extensão pgcrypto (para gen_random_uuid). Em algumas instalações usa-se uuid-ossp
-- create extension if not exists pgcrypto;

create table if not exists merchants (
  id uuid primary key default gen_random_uuid(),
  name text not null,
  emis_merchant_id text,
  created_at timestamptz default now()
);

create table if not exists locations (
  id uuid primary key default gen_random_uuid(),
  merchant_id uuid not null references merchants(id) on delete cascade,
  name text not null,
  created_at timestamptz default now()
);

create table if not exists terminals (
  id uuid primary key default gen_random_uuid(),
  location_id uuid not null references locations(id) on delete cascade,
  code text not null,
  created_at timestamptz default now()
);

create table if not exists users (
  id uuid primary key default gen_random_uuid(),
  msisdn text unique not null,
  created_at timestamptz default now()
);

create table if not exists wallets (
  id uuid primary key default gen_random_uuid(),
  user_id uuid not null references users(id) on delete cascade,
  balance_aoa numeric(18,2) not null default 0,
  bonus_aoa numeric(18,2) not null default 0,
  level int not null default 0,
  updated_at timestamptz default now()
);

create table if not exists transactions (
  id uuid primary key default gen_random_uuid(),
  wallet_id uuid not null references wallets(id) on delete cascade,
  kind text not null,              -- 'deposit','purchase','bonus','refund'
  channel text not null,           -- 'reference','mcx-deeplink','mcx-qr','emis-iframe','qr','notify'
  amount_aoa numeric(18,2) not null,
  status text not null default 'pending', -- 'pending','paid','failed','cancelled'
  meta jsonb not null default '{}'::jsonb,
  created_at timestamptz default now()
);

create table if not exists otps (
  id uuid primary key default gen_random_uuid(),
  msisdn text not null,
  code text not null,
  valid_until timestamptz not null,
  used boolean default false
);

create table if not exists webhooks (
  id uuid primary key default gen_random_uuid(),
  provider text not null,          -- 'emis','whatsapp'
  payload jsonb not null,
  signature text,
  received_at timestamptz default now()
);

-- Índices úteis
create index if not exists idx_tx_wallet on transactions(wallet_id);
create index if not exists idx_tx_meta_order on transactions((meta->>'orderId'));
create index if not exists idx_otp_msisdn on otps(msisdn);

-- Seeding rápido (um merchant/loja exemplo)
insert into merchants(id,name,emis_merchant_id)
  values(gen_random_uuid(),'KITADI','${EMIS_MERCHANT_ID}') on conflict do nothing;

=========================== src/db.js ==============================
import pg from 'pg';
const { Pool } = pg;
export const pool = new Pool({ connectionString: process.env.DATABASE_URL });
export const q = (text, params) => pool.query(text, params);

=========================== src/sse.js =============================
// Broadcast simples de Server-Sent Events (SSE) por msisdn
const channels = new Map(); // msisdn -> Set(res)

export function sseHandler(req, res){
  const msisdn = (req.query.msisdn||'').toString();
  if(!msisdn) return res.status(400).end();

  res.setHeader('Content-Type','text/event-stream');
  res.setHeader('Cache-Control','no-cache');
  res.setHeader('Connection','keep-alive');
  res.flushHeaders();

  if(!channels.has(msisdn)) channels.set(msisdn, new Set());
  channels.get(msisdn).add(res);

  res.write(`event: hello\n`);
  res.write(`data: {"ok":true}\n\n`);

  req.on('close', ()=>{
    channels.get(msisdn)?.delete(res);
  });
}

export function sseNotify(msisdn, payload){
  const set = channels.get(msisdn);
  if(!set) return;
  const data = JSON.stringify(payload);
  for(const res of set){
    try{ res.write(`event: update\n`); res.write(`data: ${data}\n\n`); }catch{ /* noop */ }
  }
}

=========================== src/app.js =============================
import express from 'express';
import cors from 'cors';
import crypto from 'crypto';
import fetch from 'node-fetch';
import { q } from './db.js';
import { sseHandler, sseNotify } from './sse.js';

const app = express();
app.use(express.json({ limit: '1mb' }));
app.use(cors({ origin: /^(https?:\/\/(localhost(:\d+)?|.*webrobots.*|.*seudominio.*))/, credentials: false }));

const nowPlus = m => new Date(Date.now() + m*60*1000);
const fmtAOA = v => Number(v).toFixed(2);

// -------- OTP via WhatsApp --------
app.post('/otp/send', async (req, res) => {
  const { msisdn } = req.body;
  const code = String(Math.floor(100000 + Math.random()*900000));
  await q('insert into otps(msisdn, code, valid_until) values($1,$2,$3)', [msisdn, code, nowPlus(10)]);

  // Simples: mensagem de texto (ideal é template aprovado)
  try {
    await fetch(`https://graph.facebook.com/v20.0/${process.env.WA_PHONE_ID}/messages`, {
      method: 'POST',
      headers: { Authorization: `Bearer ${process.env.WA_TOKEN}`, 'Content-Type': 'application/json' },
      body: JSON.stringify({ messaging_product: 'whatsapp', to: msisdn.replace('+',''), type: 'text', text: { body: `Código KITADI: ${code} (expira em 10min)` } })
    });
  } catch {}
  res.json({ ok: true });
});

app.post('/auth/verify', async (req, res) => {
  const { msisdn, otp } = req.body;
  const r = await q("select * from otps where msisdn=$1 and code=$2 and used=false and valid_until>now() order by valid_until desc limit 1", [msisdn, otp]);
  if(!r.rowCount) return res.status(401).json({ error: 'invalid_otp' });
  await q('update otps set used=true where id=$1', [r.rows[0].id]);

  let u = await q('select * from users where msisdn=$1', [msisdn]);
  if(!u.rowCount){
    const ins = await q('insert into users(msisdn) values($1) returning *', [msisdn]);
    await q('insert into wallets(user_id) values($1)', [ins.rows[0].id]);
  }
  res.json({ ok: true });
});

// -------- Cobrança (notificação simples) --------
app.post('/payments/notify', async (req, res) => {
  const { msisdn, valor } = req.body;
  try{
    await fetch(`https://graph.facebook.com/v20.0/${process.env.WA_PHONE_ID}/messages`, {
      method: 'POST',
      headers: { Authorization: `Bearer ${process.env.WA_TOKEN}`, 'Content-Type': 'application/json' },
      body: JSON.stringify({ messaging_product: 'whatsapp', to: msisdn.replace('+',''), type: 'text', text: { body: `Cobrança KITADI: ${fmtAOA(valor)} AOA` } })
    });
  }catch{}
  res.json({ ok: true });
});

// -------- Criar ordem EMIS/MCX (QR/Deeplink/Iframe) --------
app.post('/payments/mcx/order', async (req, res) => {
  const { valor, metodo, msisdn } = req.body;
  const orderId = crypto.randomUUID();

  // Associa à carteira do utilizador
  const u = await q('select id from users where msisdn=$1', [msisdn]);
  if(!u.rowCount) return res.status(400).json({ error: 'user_not_found' });
  const w = await q('select id from wallets where user_id=$1', [u.rows[0].id]);

  await q("insert into transactions(wallet_id, kind, channel, amount_aoa, status, meta) values($1,'deposit',$2,$3,'pending',$4)", [w.rows[0].id, metodo, valor, { orderId }]);

  // Integração real: chamar EMIS; abaixo apenas exemplos de retornos
  const deeplink = metodo === 'mcx-deeplink' ? `mcx://pay?merchant=${process.env.EMIS_MERCHANT_ID}&order=${orderId}&amount=${valor}` : null;
  const qr = metodo === 'mcx-qr' ? `EMIS|QR|${process.env.EMIS_MERCHANT_ID}|${orderId}|${valor}` : null;
  const iframeUrl = metodo === 'emis-iframe' ? `${process.env.EMIS_IFRAME_BASE}?merchant=${process.env.EMIS_MERCHANT_ID}&order=${orderId}&amount=${valor}` : null;

  res.json({ orderId, deeplink, qr, iframeUrl });
});

// -------- Referência/Entidade (regista intenção) --------
app.post('/payments/charge', async (req, res) => {
  const { valor, referencia, msisdn } = req.body;
  const u = await q('select id from users where msisdn=$1', [msisdn]);
  if(!u.rowCount) return res.status(400).json({ error: 'user_not_found' });
  const w = await q('select id from wallets where user_id=$1', [u.rows[0].id]);
  await q("insert into transactions(wallet_id, kind, channel, amount_aoa, status, meta) values($1,'deposit','reference',$2,'pending',$3)", [w.rows[0].id, valor, { referencia }]);
  res.json({ ok: true });
});

// -------- SSE (tempo real) --------
app.get('/events', sseHandler); // conectar com: /events?msisdn=+2449XXXXXXX

// -------- Webhook EMIS (confirma pagamento) --------
app.post('/webhooks/emis', async (req, res) => {
  const payload = req.body; // { orderId, status, amount }
  await q('insert into webhooks(provider, payload) values($1,$2)', ['emis', payload]);

  if(payload.status === 'paid'){
    const tx = await q("select * from transactions where meta->>'orderId'=$1", [payload.orderId]);
    if(tx.rowCount){
      const t = tx.rows[0];
      if(t.status !== 'paid'){
        await q('update transactions set status=\'paid\' where id=$1', [t.id]);
        const bonus = t.amount_aoa >= 20000 ? t.amount_aoa*0.12 : t.amount_aoa >= 10000 ? t.amount_aoa*0.08 : t.amount_aoa >= 5000 ? t.amount_aoa*0.05 : t.amount_aoa >= 2000 ? t.amount_aoa*0.02 : 0;
        await q('update wallets set balance_aoa = balance_aoa + $1, bonus_aoa = bonus_aoa + $2, updated_at=now() where id=$3', [t.amount_aoa, bonus, t.wallet_id]);
        await q("insert into transactions(wallet_id, kind, channel, amount_aoa, status, meta) values($1,'bonus','rule',$2,'paid',$3)", [t.wallet_id, bonus, { source: t.id }]);

        // Notifica via SSE quem estiver ligado
        const u = await q('select u.msisdn from users u join wallets w on w.user_id=u.id where w.id=$1', [t.wallet_id]);
        if(u.rowCount){ sseNotify(u.rows[0].msisdn, { type:'wallet_update', balanceDelta: t.amount_aoa, bonusDelta: bonus }); }
      }
    }
  }
  res.json({ received: true });
});

app.listen(process.env.PORT || 8080, () => {
  console.log('KITADI API on :' + (process.env.PORT || 8080));
});

=========================== README.txt =============================
1) Cria a base de dados PostgreSQL e corre o schema:
   psql "$DATABASE_URL" -f schema.sql

2) Cria .env com base em .env.example.

3) Instala dependências e arranca:
   npm install
   npm run dev

4) Frontend (HTML já fornecido):
   - Define Integracao.baseURL = URL do teu backend (HTTPS).
   - Para receber updates em tempo real, adiciona (logo após render/load):

      <script>
      const src = `${Integracao.baseURL}/events?msisdn=+244${state.msisdn||''}`;
      function connectSSE(){
        if(!state.msisdn) return; // conecta só após login
        const es = new EventSource(`${Integracao.baseURL}/events?msisdn=%2B244${state.msisdn}`);
        es.addEventListener('update', (ev)=>{
          try{ const msg = JSON.parse(ev.data);
            if(msg.type==='wallet_update'){
              state.saldo += Number(msg.balanceDelta||0);
              state.bonus += Number(msg.bonusDelta||0);
              registrarMov('Depósito','Confirmação EMIS', Number(msg.balanceDelta||0), '+');
              if(msg.bonusDelta) registrarMov('Bónus','Bónus por pacote', Number(msg.bonusDelta||0), '+');
              render();
              toast('Pagamento confirmado');
            }
          }catch{}
        });
      }
      // chamar connectSSE() depois de login bem-sucedido
      // Ex.: após Integracao.autenticar(...) retornar true, chama connectSSE();
      </script>

5) Configura o endpoint de **webhook EMIS** no painel EMIS apontando para:
   POST ${PUBLIC_BASE_URL}/webhooks/emis

6) Segurança recomendada:
   - Validar assinatura HMAC dos webhooks (cabecalho x-signature) e comparar com WEBHOOK_SECRET.
   - Idempotência: adicionar unique index em transactions(meta->>'orderId') para evitar duplos créditos.
   - CORS restrito ao teu domínio.

===================================================================
*/
