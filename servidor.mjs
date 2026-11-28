// Servidor puente (relay) público. Corre en internet (Render, Railway, Fly, una VPS...).
//
// Problema que resuelve: las APIs y cámaras de los carritos viven en IPs privadas (172.16.x, 10.x,
// 192.168.x) de SU Wi-Fi. Desde otro Wi-Fi o datos móviles esas IPs no existen.
//
//   Teléfono (cualquier red) --HTTPS--> este servidor <==WebSocket abierto== agente (PC en la red de los carritos)
//                                                                              |
//                                                              HTTP normal --> API / ESP32 / cámara
//
// El agente abre la conexión HACIA AFUERA, así que no hay que abrir puertos ni tocar el router,
// y los equipos no cambian nada de su código.
//
// La app pide:   GET https://<este-servidor>/p/172.16.20.37:8000/api/componentes/
// y este servidor se lo pasa al agente que alcanza esa IP; la respuesta (o el video MJPEG) regresa en streaming.
//
// Variables: PUENTE_TOKEN (obligatoria, la misma en la app y en el agente), PORT (la pone Render).
import http from 'node:http';
import { WebSocketServer } from 'ws';

const PORT = Number(process.env.PORT || 8787);
const TOKEN = process.env.PUENTE_TOKEN || '';
const ESPERA_CABECERA_MS = 15_000; // si el agente no contesta en 15 s, 504
const MAX_CUERPO = 5 * 1024 * 1024; // 5 MB por petición (fotos de señalética, JSON)

if (!TOKEN) {
  console.error('Falta PUENTE_TOKEN. Ejemplo:  PUENTE_TOKEN=una-clave-larga node servidor.mjs');
  process.exit(1);
}

/** @type {Map<string, {ws: import('ws').WebSocket, nombre: string, redes: string[], desde: number}>} */
const agentes = new Map();
/** Último agente que contestó bien a cada IP: así no se prueba de nuevo con todos. */
const preferido = new Map();
/** Peticiones en curso: id -> { res, agente, ... } */
const pendientes = new Map();
let siguienteId = 1;

const ipDe = (hostPuerto) => hostPuerto.replace(/:\d+$/, '');

/** "172.16." cubre a "172.16.20.37". Un agente sin redes acepta cualquier IP privada. */
function candidatos(ip) {
  const todos = [...agentes.values()].filter((a) => a.ws.readyState === 1);
  const conRed = todos.filter((a) => a.redes.length === 0 || a.redes.some((r) => ip.startsWith(r)));
  const pref = preferido.get(ip);
  return conRed.sort((a, b) => (b.nombre === pref) - (a.nombre === pref));
}

function cors(res) {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Headers', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET,POST,PUT,PATCH,DELETE,OPTIONS');
  res.setHeader('Access-Control-Expose-Headers', '*');
}

function json(res, estado, datos) {
  if (res.headersSent) return res.end();
  cors(res);
  res.writeHead(estado, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' });
  res.end(JSON.stringify(datos));
}

const SALTAR = new Set(['host', 'connection', 'keep-alive', 'transfer-encoding', 'upgrade', 'x-puente-token', 'accept-encoding', 'content-length', 'te', 'trailer']);

const servidor = http.createServer((req, res) => {
  const url = new URL(req.url, 'http://x');

  if (req.method === 'OPTIONS') {
    cors(res);
    res.writeHead(204);
    return res.end();
  }

  // Estado del puente (sin token: no revela nada sensible, solo nombres y cuántos hay)
  if (url.pathname === '/' || url.pathname === '/salud') {
    return json(res, 200, {
      ok: true,
      agentes: [...agentes.values()].map((a) => ({ nombre: a.nombre, redes: a.redes, conectadoDesde: new Date(a.desde).toISOString() })),
      ahora: Date.now(),
    });
  }

  const m = url.pathname.match(/^\/p\/([^/]+)(\/.*)?$/);
  if (!m) return json(res, 404, { detail: 'Ruta del puente desconocida' });

  // El token va en el encabezado X-Puente-Token o, para <img src> del video, en ?_pt=
  const token = req.headers['x-puente-token'] || url.searchParams.get('_pt');
  if (token !== TOKEN) return json(res, 401, { detail: 'Token del puente incorrecto' });
  url.searchParams.delete('_pt');

  const hostPuerto = decodeURIComponent(m[1]);
  const destino = `http://${hostPuerto}${m[2] || '/'}${url.search}`;

  const cabeceras = {};
  for (const [k, v] of Object.entries(req.headers)) if (!SALTAR.has(k)) cabeceras[k] = Array.isArray(v) ? v.join(', ') : v;

  const trozos = [];
  let tam = 0;
  req.on('data', (c) => {
    tam += c.length;
    if (tam > MAX_CUERPO) {
      json(res, 413, { detail: 'Petición demasiado grande' });
      req.destroy();
    } else trozos.push(c);
  });
  req.on('end', () => {
    const cuerpo = trozos.length ? Buffer.concat(trozos).toString('base64') : null;
    reenviar(res, { metodo: req.method, url: destino, cabeceras, cuerpo }, candidatos(ipDe(hostPuerto)), ipDe(hostPuerto));
  });
});

function reenviar(res, peticion, lista, ip) {
  const agente = lista.shift();
  if (!agente) {
    return json(res, 502, {
      detail: agentes.size
        ? `Ningún agente del puente alcanza ${ip}. Revisa que el agente esté en la misma red que el carrito.`
        : 'No hay ningún agente del puente conectado. Abre el agente en una PC de la red de los carritos.',
      puente: true,
    });
  }
  const id = siguienteId++ >>> 0;
  const p = {
    res,
    agente,
    cabeceraLista: false,
    temporizador: setTimeout(() => {
      terminar(id, { cancelarAgente: true });
      json(res, 504, { detail: `El carrito (${ip}) no contestó a tiempo por el puente`, puente: true });
    }, ESPERA_CABECERA_MS),
    // Si el agente no alcanza la IP se prueba con el siguiente agente
    reintentar: () => reenviar(res, peticion, lista, ip),
    ip,
  };
  pendientes.set(id, p);
  // El teléfono cerró la conexión (p. ej. dejó de ver el video): el agente deja de pedirlo
  res.on('close', () => {
    if (pendientes.has(id)) terminar(id, { cancelarAgente: true });
  });
  agente.ws.send(JSON.stringify({ t: 'req', id, ...peticion }));
}

function terminar(id, { cancelarAgente = false } = {}) {
  const p = pendientes.get(id);
  if (!p) return;
  clearTimeout(p.temporizador);
  pendientes.delete(id);
  if (cancelarAgente && p.agente.ws.readyState === 1) p.agente.ws.send(JSON.stringify({ t: 'cancelar', id }));
}

const wss = new WebSocketServer({ noServer: true, perMessageDeflate: false, maxPayload: 16 * 1024 * 1024 });

servidor.on('upgrade', (req, socket, head) => {
  const url = new URL(req.url, 'http://x');
  if (url.pathname !== '/agente' || url.searchParams.get('token') !== TOKEN) {
    socket.write('HTTP/1.1 401 Unauthorized\r\n\r\n');
    return socket.destroy();
  }
  wss.handleUpgrade(req, socket, head, (ws) => conectarAgente(ws, url.searchParams.get('nombre') || 'agente'));
});

function conectarAgente(ws, nombreBase) {
  // Dos agentes con el mismo nombre no se pisan
  let nombre = nombreBase;
  for (let i = 2; agentes.has(nombre); i++) nombre = `${nombreBase}-${i}`;
  const agente = { ws, nombre, redes: [], desde: Date.now() };
  agentes.set(nombre, agente);
  console.log(`[+] agente ${nombre} conectado (${agentes.size} en total)`);

  let vivo = true;
  ws.on('pong', () => (vivo = true));
  const latido = setInterval(() => {
    if (!vivo) return ws.terminate();
    vivo = false;
    ws.ping();
  }, 20_000);

  ws.on('message', (datos, binario) => {
    if (binario) {
      // [4 bytes id][trozo de la respuesta]
      const buf = Buffer.isBuffer(datos) ? datos : Buffer.concat(datos);
      const p = pendientes.get(buf.readUInt32BE(0));
      if (p && !p.res.writableEnded) p.res.write(buf.subarray(4));
      return;
    }
    let msg;
    try {
      msg = JSON.parse(datos.toString());
    } catch {
      return;
    }
    if (msg.t === 'hola') {
      agente.redes = Array.isArray(msg.redes) ? msg.redes.map(String) : [];
      return;
    }
    const p = pendientes.get(msg.id);
    if (!p) return;
    if (msg.t === 'cabecera') {
      clearTimeout(p.temporizador);
      p.cabeceraLista = true;
      preferido.set(p.ip, agente.nombre);
      cors(p.res);
      p.res.writeHead(msg.estado, msg.cabeceras || {});
      p.res.flushHeaders();
    } else if (msg.t === 'fin') {
      terminar(msg.id);
      p.res.end();
    } else if (msg.t === 'error') {
      terminar(msg.id);
      if (!p.cabeceraLista && msg.inalcanzable) return p.reintentar();
      if (!p.cabeceraLista) json(p.res, 502, { detail: `El carrito no respondió: ${msg.mensaje}`, puente: true });
      else p.res.end();
    }
  });

  ws.on('close', () => {
    clearInterval(latido);
    if (agentes.get(nombre) === agente) agentes.delete(nombre);
    console.log(`[-] agente ${nombre} desconectado (${agentes.size} en total)`);
    for (const [id, p] of pendientes) {
      if (p.agente !== agente) continue;
      terminar(id);
      if (!p.cabeceraLista) p.reintentar();
      else p.res.end();
    }
  });
}

servidor.keepAliveTimeout = 65_000;
servidor.headersTimeout = 70_000;
servidor.listen(PORT, () => console.log(`Puente escuchando en el puerto ${PORT}`));
