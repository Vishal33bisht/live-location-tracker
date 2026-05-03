import crypto from 'node:crypto';
import http from 'node:http';
import path from 'node:path';
import express from 'express';
import { createRemoteJWKSet, jwtVerify } from 'jose';
import { Kafka, logLevel, Partitioners } from 'kafkajs';
import { Server } from 'socket.io';

const PORT = Number(process.env.PORT ?? 8000);
const PUBLIC_URL = process.env.PUBLIC_URL ?? `http://localhost:${PORT}`;
const COOKIE_NAME = 'llt_session';
const OIDC_PENDING_COOKIE = 'llt_oidc';
const SESSION_SECRET = process.env.SESSION_SECRET ?? 'dev-location-tracker-secret-change-me';
const LOCATION_TOPIC = process.env.KAFKA_LOCATION_TOPIC ?? 'location-events';
const KAFKA_BROKERS = (process.env.KAFKA_BROKERS ?? 'localhost:9092').split(',').map((broker) => broker.trim());
const LOCATION_INTERVAL_MS = Number(process.env.LOCATION_INTERVAL_MS ?? 5000);
const KAFKA_RETRY_MS = Number(process.env.KAFKA_RETRY_MS ?? 5000);

const app = express();
const server = http.createServer(app);
const io = new Server(server);
const kafka = new Kafka({
  clientId: 'live-location-tracker',
  brokers: KAFKA_BROKERS,
  logLevel: logLevel.NOTHING,
  retry: {
    initialRetryTime: 300,
    retries: 2,
  },
});

const connectedUsers = new Map();
const recentEventIds = new Map();
const locationHistory = [];
let kafkaReady = false;
let kafkaStarting = false;
let producer;
let broadcastConsumer;
let historyConsumer;
let oidcConfigPromise;
let oidcJwks;

app.use(express.json());
app.use(express.static(path.resolve('./public')));

app.get('/api/me', (req, res) => {
  const user = getSessionUser(req);
  res.json({
    authenticated: Boolean(user),
    user,
    oidcConfigured: isOidcConfigured(),
    devLoginEnabled: !isOidcConfigured(),
    locationIntervalMs: LOCATION_INTERVAL_MS,
    kafkaReady,
  });
});

app.get('/login', async (req, res) => {
  if (!isOidcConfigured()) {
    const user = {
      id: `dev-${crypto.randomUUID()}`,
      name: `Demo User ${Math.floor(Math.random() * 900 + 100)}`,
      email: 'demo@example.local',
    };
    setCookie(res, COOKIE_NAME, signJson(user), { maxAge: 86400 });
    res.redirect('/');
    return;
  }

  try {
    const config = await getOidcConfig();
    const state = crypto.randomBytes(24).toString('base64url');
    const nonce = crypto.randomBytes(24).toString('base64url');
    const verifier = crypto.randomBytes(48).toString('base64url');
    const challenge = crypto.createHash('sha256').update(verifier).digest('base64url');

    setCookie(res, OIDC_PENDING_COOKIE, signJson({ state, nonce, verifier }), { maxAge: 600 });

    const url = new URL(config.authorization_endpoint);
    url.searchParams.set('client_id', process.env.OIDC_CLIENT_ID);
    url.searchParams.set('redirect_uri', `${PUBLIC_URL}/auth/callback`);
    url.searchParams.set('response_type', 'code');
    url.searchParams.set('scope', process.env.OIDC_SCOPE ?? 'openid profile email');
    url.searchParams.set('state', state);
    url.searchParams.set('nonce', nonce);
    url.searchParams.set('code_challenge', challenge);
    url.searchParams.set('code_challenge_method', 'S256');
    res.redirect(url.toString());
  } catch (error) {
    res.status(500).send(`OIDC login failed: ${error.message}`);
  }
});

app.get('/auth/callback', async (req, res) => {
  try {
    const pending = readSignedCookie(req, OIDC_PENDING_COOKIE);
    if (!pending || pending.state !== req.query.state || !req.query.code) {
      res.status(401).send('Invalid OIDC callback state.');
      return;
    }

    const config = await getOidcConfig();
    const body = new URLSearchParams({
      grant_type: 'authorization_code',
      code: String(req.query.code),
      redirect_uri: `${PUBLIC_URL}/auth/callback`,
      client_id: process.env.OIDC_CLIENT_ID,
      code_verifier: pending.verifier,
    });

    if (process.env.OIDC_CLIENT_SECRET) {
      body.set('client_secret', process.env.OIDC_CLIENT_SECRET);
    }

    const tokenResponse = await fetch(config.token_endpoint, {
      method: 'POST',
      headers: { 'content-type': 'application/x-www-form-urlencoded' },
      body,
    });

    if (!tokenResponse.ok) {
      throw new Error(`token endpoint returned ${tokenResponse.status}`);
    }

    const tokens = await tokenResponse.json();
    const claims = await verifyIdToken(tokens.id_token, config);
    if (claims.nonce !== pending.nonce) {
      res.status(401).send('Invalid OIDC ID token.');
      return;
    }

    const user = {
      id: String(claims.sub),
      name: claims.name ?? claims.preferred_username ?? claims.email ?? 'OIDC User',
      email: claims.email ?? '',
      issuer: claims.iss,
    };

    setCookie(res, COOKIE_NAME, signJson(user), { maxAge: 86400 });
    clearCookie(res, OIDC_PENDING_COOKIE);
    res.redirect('/');
  } catch (error) {
    res.status(500).send(`OIDC callback failed: ${error.message}`);
  }
});

app.post('/logout', (req, res) => {
  clearCookie(res, COOKIE_NAME);
  res.json({ ok: true });
});

app.get('/api/history', requireHttpAuth, (req, res) => {
  res.json(locationHistory.slice(-100));
});

io.use((socket, next) => {
  const user = getSessionUser(socket.request);
  if (!user) {
    next(new Error('authentication required'));
    return;
  }

  socket.user = user;
  next();
});

io.on('connection', (socket) => {
  connectedUsers.set(socket.user.id, {
    user: socket.user,
    socketId: socket.id,
    connectedAt: new Date().toISOString(),
  });

  socket.emit('presence:snapshot', [...connectedUsers.values()].map(({ user, connectedAt }) => ({ user, connectedAt })));
  socket.broadcast.emit('presence:online', { user: socket.user });

  socket.on('location:update', async (payload, ack) => {
    try {
      const valid = validateLocation(payload);
      if (!valid.ok) {
        ack?.({ ok: false, error: valid.error });
        return;
      }

      if (!kafkaReady) {
        ack?.({ ok: false, error: 'Kafka is not connected yet.' });
        return;
      }

      const event = {
        id: payload.id || crypto.randomUUID(),
        userId: socket.user.id,
        userName: socket.user.name,
        latitude: valid.latitude,
        longitude: valid.longitude,
        accuracy: valid.accuracy,
        speed: valid.speed,
        heading: valid.heading,
        createdAt: new Date().toISOString(),
      };

      await producer.send({
        topic: LOCATION_TOPIC,
        messages: [{ key: event.userId, value: JSON.stringify(event) }],
      });
      ack?.({ ok: true, eventId: event.id });
    } catch (error) {
      ack?.({ ok: false, error: error.message });
    }
  });

  socket.on('disconnect', () => {
    connectedUsers.delete(socket.user.id);
    socket.broadcast.emit('presence:offline', { userId: socket.user.id });
  });
});

async function startKafkaFlow() {
  if (kafkaReady || kafkaStarting) return;
  kafkaStarting = true;

  const admin = kafka.admin();
  producer = kafka.producer({ createPartitioner: Partitioners.LegacyPartitioner });
  broadcastConsumer = kafka.consumer({ groupId: 'location-socket-broadcaster' });
  historyConsumer = kafka.consumer({ groupId: 'location-history-processor' });

  try {
    await admin.connect();
    await admin.createTopics({
      waitForLeaders: true,
      topics: [{ topic: LOCATION_TOPIC, numPartitions: 1, replicationFactor: 1 }],
    });
    await admin.disconnect();

    await producer.connect();
    await broadcastConsumer.connect();
    await historyConsumer.connect();

    await broadcastConsumer.subscribe({ topic: LOCATION_TOPIC, fromBeginning: false });
    await historyConsumer.subscribe({ topic: LOCATION_TOPIC, fromBeginning: false });

    await broadcastConsumer.run({
      eachMessage: async ({ message }) => {
        const event = parseKafkaEvent(message.value);
        if (!event || isDuplicate(`broadcast:${event.id}`)) return;
        io.emit('location:updated', event);
      },
    });

    await historyConsumer.run({
      eachMessage: async ({ message }) => {
        const event = parseKafkaEvent(message.value);
        if (!event || isDuplicate(`history:${event.id}`)) return;
        locationHistory.push({ ...event, processedAt: new Date().toISOString() });
        if (locationHistory.length > 1000) locationHistory.shift();
        console.log(`[history] stored location for ${event.userName} (${event.latitude}, ${event.longitude})`);
      },
    });

    kafkaReady = true;
    kafkaStarting = false;
    console.log(`Kafka connected. Publishing and consuming topic "${LOCATION_TOPIC}" via ${KAFKA_BROKERS.join(', ')}`);
  } catch (error) {
    kafkaReady = false;
    kafkaStarting = false;
    await Promise.allSettled([
      admin.disconnect(),
      producer.disconnect(),
      broadcastConsumer.disconnect(),
      historyConsumer.disconnect(),
    ]);

    console.error(`Kafka is not reachable at ${KAFKA_BROKERS.join(', ')}. Retrying in ${KAFKA_RETRY_MS / 1000}s.`);
    console.error('Start Kafka with: docker compose up -d kafka');
    setTimeout(startKafkaFlow, KAFKA_RETRY_MS).unref();
  }
}

function requireHttpAuth(req, res, next) {
  if (!getSessionUser(req)) {
    res.status(401).json({ error: 'authentication required' });
    return;
  }
  next();
}

function validateLocation(payload = {}) {
  const latitude = Number(payload.latitude);
  const longitude = Number(payload.longitude);
  const accuracy = payload.accuracy == null ? null : Number(payload.accuracy);
  const speed = payload.speed == null ? null : Number(payload.speed);
  const heading = payload.heading == null ? null : Number(payload.heading);

  if (!Number.isFinite(latitude) || latitude < -90 || latitude > 90) {
    return { ok: false, error: 'Latitude must be between -90 and 90.' };
  }
  if (!Number.isFinite(longitude) || longitude < -180 || longitude > 180) {
    return { ok: false, error: 'Longitude must be between -180 and 180.' };
  }
  if (accuracy != null && (!Number.isFinite(accuracy) || accuracy < 0)) {
    return { ok: false, error: 'Accuracy must be a positive number.' };
  }

  return { ok: true, latitude, longitude, accuracy, speed, heading };
}

function parseKafkaEvent(value) {
  try {
    const event = JSON.parse(value.toString());
    if (!event.id || !event.userId) return null;
    return event;
  } catch {
    return null;
  }
}

function isDuplicate(key) {
  const now = Date.now();
  for (const [eventId, seenAt] of recentEventIds) {
    if (now - seenAt > 5 * 60 * 1000) recentEventIds.delete(eventId);
  }
  if (recentEventIds.has(key)) return true;
  recentEventIds.set(key, now);
  return false;
}

function isOidcConfigured() {
  return Boolean(process.env.OIDC_ISSUER && process.env.OIDC_CLIENT_ID);
}

async function getOidcConfig() {
  if (!oidcConfigPromise) {
    oidcConfigPromise = fetch(`${process.env.OIDC_ISSUER.replace(/\/$/, '')}/.well-known/openid-configuration`)
      .then((response) => {
        if (!response.ok) throw new Error(`discovery endpoint returned ${response.status}`);
        return response.json();
      });
  }
  return oidcConfigPromise;
}

function getSessionUser(req) {
  return readSignedCookie(req, COOKIE_NAME);
}

function readSignedCookie(req, name) {
  const raw = parseCookies(req.headers.cookie ?? '')[name];
  if (!raw) return null;
  const [payload, signature] = raw.split('.');
  if (!payload || !signature) return null;
  const expected = sign(payload);
  if (signature.length !== expected.length) return null;
  if (!crypto.timingSafeEqual(Buffer.from(signature), Buffer.from(expected))) return null;
  try {
    return JSON.parse(Buffer.from(payload, 'base64url').toString('utf8'));
  } catch {
    return null;
  }
}

function signJson(value) {
  const payload = Buffer.from(JSON.stringify(value)).toString('base64url');
  return `${payload}.${sign(payload)}`;
}

function sign(payload) {
  return crypto.createHmac('sha256', SESSION_SECRET).update(payload).digest('base64url');
}

function setCookie(res, name, value, options = {}) {
  const parts = [
    `${name}=${value}`,
    'Path=/',
    'HttpOnly',
    'SameSite=Lax',
    `Max-Age=${options.maxAge ?? 3600}`,
  ];
  if (process.env.NODE_ENV === 'production') parts.push('Secure');
  res.append('Set-Cookie', parts.join('; '));
}

function clearCookie(res, name) {
  res.append('Set-Cookie', `${name}=; Path=/; HttpOnly; SameSite=Lax; Max-Age=0`);
}

function parseCookies(header) {
  return Object.fromEntries(
    header
      .split(';')
      .map((cookie) => cookie.trim().split('='))
      .filter(([name, value]) => name && value)
  );
}

async function verifyIdToken(token, config) {
  if (!token) throw new Error('missing ID token');
  if (!oidcJwks) oidcJwks = createRemoteJWKSet(new URL(config.jwks_uri));

  const { payload } = await jwtVerify(token, oidcJwks, {
    issuer: process.env.OIDC_ISSUER,
    audience: process.env.OIDC_CLIENT_ID,
  });

  return payload;
}

startKafkaFlow();

server.on('error', (error) => {
  if (error.code === 'EADDRINUSE') {
    console.error(`Port ${PORT} is already in use. Stop the other server or run this app with PORT=8001.`);
    process.exit(1);
  }

  throw error;
});

server.listen(PORT, () => {
  console.log(`Server running at ${PUBLIC_URL}`);
});
