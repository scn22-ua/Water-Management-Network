const http = require('http');
const https = require('https');
const fs = require('fs');
const crypto = require('crypto');
const path = require('path');
const { URL } = require('url');
const { execFileSync } = require('child_process');

const PORT = parseInt(process.env.PORT || process.env.FRONT_PORT || '8080', 10);
// Normaliza API_CENTRAL_URL: si en Railway se pone solo el dominio
// (ej: "central-production.up.railway.app") se anade el esquema; antes
// new URL() lanzaba una excepcion y tumbaba el servidor en cada peticion /api.
function normalizarUrlCentral(raw) {
    let url = (raw || 'http://127.0.0.1:3000').trim().replace(/\/+$/, '');
    if (!/^https?:\/\//i.test(url)) {
        const esInterna = /^(localhost|127\.|10\.|192\.168\.|172\.|[\w-]+\.railway\.internal|[\w-]+(:\d+)?$)/i.test(url);
        url = (esInterna ? 'http://' : 'https://') + url;
    }
    return url;
}
const API_CENTRAL_URL = normalizarUrlCentral(process.env.API_CENTRAL_URL);

const PUBLIC_DIR = path.join(__dirname, 'public');

// ─── HTTPS con certificado autofirmado a nombre del autor ────────────────────
// En local/Docker se sirve HTTPS. En Railway se sirve HTTP porque su borde ya
// pone TLS. Forzar con FRONT_SSL=1/0 o desactivar con FRONT_NO_SSL=1.
const CERT_OWNER_NAME = process.env.CERT_OWNER_NAME || 'Sergio Cortes Netlennii';
const CERT_ORGANIZATION = process.env.CERT_ORGANIZATION || 'Universidad de Alicante';
const CERT_ORG_UNIT = process.env.CERT_ORG_UNIT || 'Sistemas Distribuidos 26/27 - WaterManagement';
const CERT_DIR = process.env.CERT_DIR || path.join(__dirname, 'certs');
const CERT_PATH = path.join(CERT_DIR, 'front.crt');
const KEY_PATH = path.join(CERT_DIR, 'front.key');

function sslEnabled() {
    if (process.env.FRONT_NO_SSL === '1') return false;
    if (process.env.FRONT_SSL !== undefined) return process.env.FRONT_SSL === '1';
    return !(process.env.RAILWAY_ENVIRONMENT || process.env.RAILWAY_PROJECT_ID);
}

function certHasOwner() {
    try {
        const pem = fs.readFileSync(CERT_PATH);
        const cert = new crypto.X509Certificate(pem);
        const stillValid = new Date(cert.validTo).getTime() - Date.now() > 7 * 24 * 3600 * 1000;
        return stillValid && cert.subject.includes(`CN=${CERT_OWNER_NAME}`) && fs.existsSync(KEY_PATH);
    } catch (e) {
        return false;
    }
}

function ensureCert() {
    if (certHasOwner()) return true;
    fs.mkdirSync(CERT_DIR, { recursive: true });
    const extra = (process.env.CERT_EXTRA_HOSTS || '').split(',').map(h => h.trim()).filter(Boolean);
    const dns = ['localhost', 'host.docker.internal', 'wm_front', ...extra.filter(h => !/^[0-9.]+$/.test(h))];
    const ips = ['127.0.0.1', ...extra.filter(h => /^[0-9.]+$/.test(h))];
    const san = [...dns.map(d => `DNS:${d}`), ...ips.map(i => `IP:${i}`)].join(',');
    const esc = v => String(v).replace(/[\\/]/g, m => '\\' + m);
    const subj = `/C=ES/ST=Alicante/L=Alicante/O=${esc(CERT_ORGANIZATION)}/OU=${esc(CERT_ORG_UNIT)}/OU=front/CN=${esc(CERT_OWNER_NAME)}`;
    try {
        execFileSync('openssl', [
            'req', '-x509', '-newkey', 'rsa:2048', '-sha256', '-nodes',
            '-days', process.env.CERT_DAYS || '365',
            '-keyout', KEY_PATH, '-out', CERT_PATH,
            '-subj', subj,
            '-addext', `subjectAltName=${san}`,
            '-addext', 'extendedKeyUsage=serverAuth',
        ], { stdio: 'ignore' });
        console.log(`Certificado autofirmado generado: ${CERT_PATH} (CN=${CERT_OWNER_NAME})`);
        return true;
    } catch (e) {
        console.error(`No se pudo generar el certificado con openssl: ${e.message}`);
        return false;
    }
}

// Cabeceras hop-by-hop que un proxy no debe reenviar
const HOP_BY_HOP = new Set([
    'connection', 'keep-alive', 'proxy-authenticate', 'proxy-authorization',
    'te', 'trailer', 'transfer-encoding', 'upgrade', 'host',
]);
const PROXY_TIMEOUT_MS = parseInt(process.env.PROXY_TIMEOUT_MS || '8000', 10);

function enviarJson(res, status, obj) {
    res.writeHead(status, {
        'Content-Type': 'application/json; charset=utf-8',
        'Cache-Control': 'no-store',
        'Access-Control-Allow-Origin': '*',
    });
    res.end(JSON.stringify(obj));
}

function proxyToCentral(req, res) {
    let targetUrl;
    try {
        targetUrl = new URL(req.url, API_CENTRAL_URL + '/');
    } catch (err) {
        return enviarJson(res, 500, { error: 'API_CENTRAL_URL invalida', target: API_CENTRAL_URL, detail: err.message });
    }
    const isHttps = targetUrl.protocol === 'https:';
    const client = isHttps ? https : http;

    const headers = {};
    for (const [k, v] of Object.entries(req.headers)) {
        if (!HOP_BY_HOP.has(k.toLowerCase())) headers[k] = v;
    }
    headers['host'] = targetUrl.host;
    // Sin compresion: antes se reenviaba "accept-encoding: gzip" pero no se devolvia
    // la cabecera Content-Encoding, y si el upstream (Railway, ngrok...) comprimia,
    // el navegador recibia binario y fallaba al parsear el JSON.
    headers['accept-encoding'] = 'identity';
    headers['ngrok-skip-browser-warning'] = '1';
    const ipCliente = req.socket.remoteAddress || '';
    headers['x-forwarded-for'] = req.headers['x-forwarded-for'] ? `${req.headers['x-forwarded-for']}, ${ipCliente}` : ipCliente;

    const options = {
        protocol: targetUrl.protocol,
        hostname: targetUrl.hostname,
        port: targetUrl.port || (isHttps ? 443 : 80),
        path: targetUrl.pathname + targetUrl.search,
        method: req.method,
        headers,
        rejectUnauthorized: false,   // la Central usa un certificado autofirmado
        timeout: PROXY_TIMEOUT_MS,
    };

    const proxyReq = client.request(options, (proxyRes) => {
        // API_Central puede caer a mitad de una respuesta: no debe tumbar el Front
        proxyRes.on('error', () => res.destroy());
        const outHeaders = {};
        for (const [k, v] of Object.entries(proxyRes.headers)) {
            if (!HOP_BY_HOP.has(k.toLowerCase())) outHeaders[k] = v;
        }
        outHeaders['access-control-allow-origin'] = '*';
        outHeaders['cache-control'] = 'no-store';
        if (!outHeaders['content-type']) outHeaders['content-type'] = 'application/json; charset=utf-8';
        res.writeHead(proxyRes.statusCode || 502, outHeaders);
        proxyRes.pipe(res, { end: true });
    });

    proxyReq.on('timeout', () => {
        proxyReq.destroy(new Error(`Timeout (${PROXY_TIMEOUT_MS} ms) esperando a API_Central`));
    });

    proxyReq.on('error', (err) => {
        if (res.headersSent) { res.end(); return; }
        enviarJson(res, 502, {
            error: 'API_Central no disponible',
            target: API_CENTRAL_URL,
            detail: err.message,
        });
    });

    req.on('error', () => proxyReq.destroy());
    req.pipe(proxyReq, { end: true });
}

const MIME = {
    '.html': 'text/html; charset=utf-8',
    '.js': 'application/javascript; charset=utf-8',
    '.css': 'text/css; charset=utf-8',
    '.json': 'application/json; charset=utf-8',
    '.svg': 'image/svg+xml',
    '.png': 'image/png',
    '.ico': 'image/x-icon',
};

function handler(req, res) {
    let pathname;
    try {
        // Quitar query string / hash (antes "/?x=1" devolvia 404)
        pathname = decodeURIComponent((req.url || '/').split('?')[0].split('#')[0]);
    } catch (e) {
        res.writeHead(400, { 'Content-Type': 'text/plain; charset=utf-8' });
        return res.end('Bad request');
    }

    if (pathname.startsWith('/api/')) {
        return proxyToCentral(req, res);
    }
    if (pathname === '/config.json') {
        return enviarJson(res, 200, { apiCentralUrl: API_CENTRAL_URL });
    }
    if (pathname === '/health') {
        return enviarJson(res, 200, { status: 'ok', service: 'front', apiCentralUrl: API_CENTRAL_URL });
    }
    if (pathname === '/favicon.ico') {   // evita el 404 en la consola del navegador
        res.writeHead(204);
        return res.end();
    }

    const filePath = path.normalize(path.join(PUBLIC_DIR, pathname === '/' ? 'index.html' : pathname));
    if (!filePath.startsWith(PUBLIC_DIR + path.sep) || !fs.existsSync(filePath) || !fs.statSync(filePath).isFile()) {
        res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
        return res.end('Not found');
    }

    res.writeHead(200, {
        'Content-Type': MIME[path.extname(filePath)] || 'application/octet-stream',
        'Cache-Control': 'no-cache',
    });
    fs.createReadStream(filePath).pipe(res);
}

process.on('uncaughtException', (err) => console.error(`Error no controlado: ${err.message}`));

const useSsl = sslEnabled() && ensureCert();
const server = useSsl
    ? https.createServer({ cert: fs.readFileSync(CERT_PATH), key: fs.readFileSync(KEY_PATH) }, handler)
    : http.createServer(handler);

server.on('error', (err) => { console.error(`No se pudo arrancar el Front: ${err.message}`); process.exit(1); });
server.listen(PORT, '0.0.0.0', () => {
    console.log(`Front (Node.js) escuchando en ${useSsl ? 'https' : 'http'}://0.0.0.0:${PORT}`);
    console.log(`Consumiendo API_Central en: ${API_CENTRAL_URL}`);
});
