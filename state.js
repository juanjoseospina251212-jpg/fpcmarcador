// Relé de estado para el overlay (Vercel Serverless Function).
// El panel envía mensajes (POST) y el overlay de OBS los lee (GET) por sondeo.
// - Sin configurar nada: el estado vive en memoria (el panel lo reenvía cada 2 s y se recupera solo).
// - Con Vercel KV / Upstash Redis conectado al proyecto (variables KV_REST_API_URL y KV_REST_API_TOKEN):
//   el estado es persistente y compartido entre instancias, así el overlay carga siempre al instante.
const mem = global.__rooms || (global.__rooms = {});
const EPOCH = global.__epoch || (global.__epoch = Math.random().toString(36).slice(2, 8));
const KVU = process.env.KV_REST_API_URL || process.env.UPSTASH_REDIS_REST_URL;
const KVT = process.env.KV_REST_API_TOKEN || process.env.UPSTASH_REDIS_REST_TOKEN;

async function kv(cmds) {
  const r = await fetch(KVU + '/pipeline', { method: 'POST', headers: { Authorization: 'Bearer ' + KVT, 'Content-Type': 'application/json' }, body: JSON.stringify(cmds) });
  if (!r.ok) throw new Error('kv ' + r.status);
  return (await r.json()).map(x => x.result);
}

module.exports = async (req, res) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Headers', 'content-type');
  res.setHeader('Cache-Control', 'no-store');
  if (req.method === 'OPTIONS') return res.status(204).end();
  const room = String(req.query.room || '').replace(/[^A-Za-z0-9_-]/g, '').slice(0, 40);
  if (!room) return res.status(400).json({ error: 'room' });

  if (req.method === 'POST') {
    let b = req.body;
    if (typeof b === 'string') { try { b = JSON.parse(b); } catch (e) { b = {}; } }
    const msgs = (b && b.msgs) || [];
    if (KVU && KVT) {
      try {
        const base = Date.now() * 1000, cmds = [];
        let last = 0;
        msgs.forEach((m, i) => {
          const id = base + i; last = id;
          cmds.push(['RPUSH', 'q:' + room, JSON.stringify({ id, m })]);
          if (m.t === 'state') cmds.push(['SET', 's:' + room, JSON.stringify(m), 'EX', '172800']);
          if (m.t === 'img') cmds.push(['HSET', 'i:' + room, m.k, JSON.stringify(m)]);
        });
        if (cmds.length) { cmds.push(['LTRIM', 'q:' + room, '-300', '-1'], ['EXPIRE', 'q:' + room, '172800'], ['EXPIRE', 'i:' + room, '172800']); await kv(cmds); }
        return res.status(200).json({ epoch: 'kv', id: last });
      } catch (e) { /* si KV falla se usa memoria */ }
    }
    const r = mem[room] || (mem[room] = { id: 0, q: [], state: null, img: {} });
    msgs.forEach(m => {
      r.q.push({ id: ++r.id, m });
      if (m.t === 'state') r.state = m;
      if (m.t === 'img') r.img[m.k] = m;
    });
    if (r.q.length > 300) r.q = r.q.slice(-300);
    return res.status(200).json({ epoch: EPOCH, id: r.id });
  }

  const since = +req.query.since || 0;
  if (KVU && KVT) {
    try {
      const fresh = !(req.query.epoch === 'kv' && since > 0);
      const [st, imgs, q] = await kv([['GET', 's:' + room], ['HGETALL', 'i:' + room], ['LRANGE', 'q:' + room, '-300', '-1']]);
      const list = (q || []).map(x => JSON.parse(x)), last = list.length ? list[list.length - 1].id : 0;
      let items;
      if (fresh) {
        items = [];
        for (let i = 0; imgs && i < imgs.length; i += 2) items.push({ id: last, m: JSON.parse(imgs[i + 1]) });
        if (st) items.push({ id: last, m: JSON.parse(st) });
      } else items = list.filter(x => x.id > since);
      return res.status(200).json({ epoch: 'kv', id: last, fresh, items });
    } catch (e) { /* cae a memoria */ }
  }
  const r = mem[room] || (mem[room] = { id: 0, q: [], state: null, img: {} });
  const fresh = !(req.query.epoch === EPOCH && since > 0);
  const items = fresh
    ? Object.values(r.img).concat(r.state ? [r.state] : []).map(m => ({ id: r.id, m }))
    : r.q.filter(x => x.id > since);
  res.status(200).json({ epoch: EPOCH, id: r.id, fresh, items });
};
