// Mando a distancia de la presentación.
// El móvil deja órdenes ("next", "prev", "hello") en una cola y el PC las recoge.
// El PC publica en qué diapositiva y paso está para que el móvil lo muestre.
// Guarda los datos en Upstash Redis (se conecta desde Vercel → Storage). Todo caduca a las 6 horas.

// Acepta cualquier prefijo elegido al conectar la base de datos (KV_, STORAGE_, UPSTASH_REDIS_…).
const envBySuffix = suffix => {
  const key = Object.keys(process.env).find(k => k.endsWith(suffix) && !k.includes('READ_ONLY'));
  return key ? process.env[key] : undefined;
};
const REDIS_URL = process.env.KV_REST_API_URL || process.env.UPSTASH_REDIS_REST_URL || envBySuffix('_REST_API_URL') || envBySuffix('_REDIS_REST_URL');
const REDIS_TOKEN = process.env.KV_REST_API_TOKEN || process.env.UPSTASH_REDIS_REST_TOKEN || envBySuffix('_REST_API_TOKEN') || envBySuffix('_REDIS_REST_TOKEN');
const TTL = 6 * 3600;
const CMDS = new Set(['next', 'prev', 'hello']);

async function redis(commands) {
  const r = await fetch(`${REDIS_URL}/pipeline`, {
    method: 'POST',
    headers: { Authorization: `Bearer ${REDIS_TOKEN}`, 'Content-Type': 'application/json' },
    body: JSON.stringify(commands)
  });
  if (!r.ok) throw new Error(`Upstash respondió ${r.status}`);
  return (await r.json()).map(x => { if (x.error) throw new Error(x.error); return x.result; });
}

function readBody(req) {
  if (req.body && typeof req.body === 'object') return req.body;
  try { return JSON.parse(req.body || '{}'); } catch (e) { return {}; }
}

module.exports = async (req, res) => {
  res.setHeader('Cache-Control', 'no-store');
  const q = req.method === 'GET' ? (req.query || {}) : readBody(req);

  if (q.ping) return res.status(200).json({ ok: true, configured: Boolean(REDIS_URL && REDIS_TOKEN) });
  if (!REDIS_URL || !REDIS_TOKEN) return res.status(500).json({ error: 'Falta conectar Upstash Redis al proyecto' });

  const room = String(q.room || '');
  if (!/^[a-z0-9]{6,16}$/.test(room)) return res.status(400).json({ error: 'Sala no válida' });
  const queue = `mando:${room}:q`, stateKey = `mando:${room}:s`;

  try {
    if (req.method === 'GET') {
      // Móvil: estado actual del PC
      if (q.state) {
        const [s] = await redis([['GET', stateKey]]);
        return res.status(200).json({ state: s ? JSON.parse(s) : null });
      }
      // PC: órdenes nuevas desde la posición "after" (after = -1 → solo devuelve la posición actual)
      const after = parseInt(q.after, 10);
      if (!(after >= 0)) {
        const [n] = await redis([['LLEN', queue]]);
        return res.status(200).json({ cmds: [], next: n });
      }
      const [list] = await redis([['LRANGE', queue, after, after + 49]]);
      return res.status(200).json({ cmds: list, next: after + list.length });
    }

    if (req.method === 'POST') {
      if (q.cmd) {
        if (!CMDS.has(q.cmd)) return res.status(400).json({ error: 'Orden no válida' });
        await redis([['RPUSH', queue, q.cmd], ['EXPIRE', queue, TTL]]);
        return res.status(200).json({ ok: true });
      }
      if (q.state && typeof q.state === 'object') {
        const st = { i: q.state.i | 0, s: q.state.s | 0, t: Date.now() };
        await redis([['SET', stateKey, JSON.stringify(st), 'EX', TTL]]);
        return res.status(200).json({ ok: true });
      }
      return res.status(400).json({ error: 'Falta la orden o el estado' });
    }

    res.setHeader('Allow', 'GET, POST');
    return res.status(405).json({ error: 'Método no admitido' });
  } catch (e) {
    return res.status(502).json({ error: String(e.message || e) });
  }
};
