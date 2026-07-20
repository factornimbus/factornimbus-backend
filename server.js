require('dotenv').config();
const express = require('express');
const http = require('http');
const cors = require('cors');
const axios = require('axios');
const { Server } = require('socket.io');
const ioClient = require('socket.io-client');

const API_KEY = process.env.AMBIENT_API_KEY;
const APPLICATION_KEY = process.env.AMBIENT_APPLICATION_KEY;
const PORT = process.env.PORT || 3000;

if (!API_KEY || !APPLICATION_KEY) {
  console.error(
    '[Factornimbus] Faltan AMBIENT_API_KEY y/o AMBIENT_APPLICATION_KEY en el archivo .env'
  );
  process.exit(1);
}

const app = express();
app.use(cors());
const server = http.createServer(app);

// Socket.IO propio: es lo que va a consumir la app móvil
const io = new Server(server, {
  cors: { origin: '*' },
});

// Cache en memoria de TODAS las estaciones, indexadas por MAC address
// stations = { "AA:BB:CC:DD:EE:FF": { info: {...}, data: {...}, updatedAt: "..." }, ... }
let stations = {};
let realtimeConnected = false;

function stationsAsArray() {
  return Object.entries(stations).map(([macAddress, s]) => ({
    macAddress,
    name: s.info?.name || macAddress,
    location: s.info?.location || null,
    data: s.data || {},
    updatedAt: s.updatedAt || null,
  }));
}

function broadcastStations(source) {
  io.emit('weather-update', { stations: stationsAsArray(), source });
}

// ---------------------------------------------------------------
// 1) Conexión al feed en vivo (Realtime API) de Ambient Weather
//    El feed en vivo manda un evento "data" por cada estación que
//    se actualiza, incluyendo su MAC address dentro del payload.
// ---------------------------------------------------------------
const awClient = ioClient('https://api.ambientweather.net', {
  path: '/v1/real_time',
  query: { apiKey: API_KEY, applicationKey: APPLICATION_KEY },
  transports: ['websocket'],
});

awClient.on('connect', () => {
  realtimeConnected = true;
  console.log('[Factornimbus] Conectado al feed en vivo de Ambient Weather');
});

awClient.on('subscribed', (data) => {
  console.log('[Factornimbus] Suscripción confirmada:', JSON.stringify(data));
});

awClient.on('data', (data) => {
  const mac = data.macAddress || data.mac_address || 'desconocida';
  stations[mac] = {
    info: stations[mac]?.info || { name: mac },
    data,
    updatedAt: new Date().toISOString(),
  };
  broadcastStations('realtime');
});

awClient.on('disconnect', () => {
  realtimeConnected = false;
  console.log('[Factornimbus] Desconectado del feed en vivo, se usará polling de respaldo');
});

awClient.on('connect_error', (err) => {
  realtimeConnected = false;
  console.error('[Factornimbus] Error de conexión al feed en vivo:', err.message);
});

// ---------------------------------------------------------------
// 2) Polling de respaldo por REST (por si el realtime se cae)
//    /v1/devices devuelve un ARRAY con TODAS las estaciones de la
//    cuenta, así que las recorremos todas, no solo la primera.
// ---------------------------------------------------------------
async function pollFallback() {
  if (realtimeConnected) return; // el realtime ya nos está alimentando
  try {
    const res = await axios.get('https://api.ambientweather.net/v1/devices', {
      params: { apiKey: API_KEY, applicationKey: APPLICATION_KEY },
    });
    if (Array.isArray(res.data)) {
      const now = new Date().toISOString();
      res.data.forEach((device) => {
        const mac = device.macAddress;
        stations[mac] = {
          info: { name: device.info?.name || mac, location: device.info?.location || null },
          data: device.lastData || {},
          updatedAt: now,
        };
      });
      broadcastStations('polling');
    }
  } catch (err) {
    console.error('[Factornimbus] Error en polling de respaldo:', err.message);
  }
}
setInterval(pollFallback, 60 * 1000);
pollFallback();

// ---------------------------------------------------------------
// 3) API REST propia (útil para debug o para clientes sin sockets)
// ---------------------------------------------------------------
app.get('/api/latest', (req, res) => {
  res.json({ stations: stationsAsArray(), realtimeConnected });
});

app.get('/health', (req, res) => {
  res.json({ status: 'ok', realtimeConnected, stationCount: Object.keys(stations).length });
});

// ---------------------------------------------------------------
// 3b) Historial de una estación puntual (para gráficos)
//     Ambient Weather guarda lecturas cada ~5 minutos. Con limit=288
//     traemos aprox. las últimas 24 horas.
//     GET /api/history/AA:BB:CC:DD:EE:FF?limit=288
// ---------------------------------------------------------------
const historyCache = {}; // { macAddress: { data: [...], fetchedAt: timestamp } }
const HISTORY_CACHE_MS = 5 * 60 * 1000; // 5 minutos

app.get('/api/history/:macAddress', async (req, res) => {
  const { macAddress } = req.params;
  const limit = Math.min(parseInt(req.query.limit, 10) || 288, 288);

  const cached = historyCache[macAddress];
  if (cached && Date.now() - cached.fetchedAt < HISTORY_CACHE_MS) {
    return res.json({ macAddress, history: cached.data, cached: true });
  }

  try {
    const response = await axios.get(
      `https://api.ambientweather.net/v1/devices/${macAddress}`,
      { params: { apiKey: API_KEY, applicationKey: APPLICATION_KEY, limit } }
    );
    const history = Array.isArray(response.data) ? response.data : [];
    historyCache[macAddress] = { data: history, fetchedAt: Date.now() };
    res.json({ macAddress, history, cached: false });
  } catch (err) {
    console.error('[Factornimbus] Error obteniendo historial:', err.message);
    // Si falla pero tenemos algo viejo en cache, devolvemos eso antes que nada
    if (cached) {
      return res.json({ macAddress, history: cached.data, cached: true, stale: true });
    }
    res.status(500).json({ error: 'No se pudo obtener el historial' });
  }
});

// ---------------------------------------------------------------
// 4) Conexiones desde la app móvil
// ---------------------------------------------------------------
io.on('connection', (socket) => {
  console.log('[Factornimbus] App móvil conectada:', socket.id);
  socket.emit('weather-update', { stations: stationsAsArray(), source: 'cache' });

  socket.on('disconnect', () => {
    console.log('[Factornimbus] App móvil desconectada:', socket.id);
  });
});

server.listen(PORT, '0.0.0.0', () => {
  console.log(`[Factornimbus] Backend corriendo en el puerto ${PORT}`);
});

