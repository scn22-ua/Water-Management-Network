const http = require('http');
const https = require('https');
const fs = require('fs');
const path = require('path');
const { URL } = require('url');

const PORT = parseInt(process.env.PORT || process.env.FRONT_PORT || '8080', 10);
const API_CENTRAL_URL = (process.env.API_CENTRAL_URL || 'http://127.0.0.1:3000').replace(/\/+$/, '');

const PUBLIC_DIR = path.join(__dirname, 'public');

function proxyToCentral(req, res) {
    const targetUrl = new URL(API_CENTRAL_URL + req.url);
    const isHttps = targetUrl.protocol === 'https:';
    const client = isHttps ? https : http;

    const options = {
        hostname: targetUrl.hostname,
        port: targetUrl.port || (isHttps ? 443 : 80),
        path: targetUrl.pathname + targetUrl.search,
        method: req.method,
        headers: {
            ...req.headers,
            host: targetUrl.host,
        },
        rejectUnauthorized: false,
    };

    const proxyReq = client.request(options, (proxyRes) => {
        res.writeHead(proxyRes.statusCode || 502, {
            'Content-Type': proxyRes.headers['content-type'] || 'application/json',
            'Access-Control-Allow-Origin': '*',
        });
        proxyRes.pipe(res, { end: true });
    });

    proxyReq.on('error', (err) => {
        res.writeHead(502, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({
            error: 'No se pudo conectar con API_Central',
            target: API_CENTRAL_URL,
            detail: err.message
        }));
    });

    req.pipe(proxyReq, { end: true });
}

const server = http.createServer((req, res) => {
    if (req.url.startsWith('/api/')) {
        return proxyToCentral(req, res);
    }

    if (req.url === '/config.json') {
        res.writeHead(200, { 'Content-Type': 'application/json' });
        return res.end(JSON.stringify({ apiCentralUrl: API_CENTRAL_URL }));
    }

    const filePath = path.join(PUBLIC_DIR, req.url === '/' ? 'index.html' : req.url);
    if (!filePath.startsWith(PUBLIC_DIR) || !fs.existsSync(filePath)) {
        res.writeHead(404, { 'Content-Type': 'text/plain' });
        return res.end('Not found');
    }

    const ext = path.extname(filePath);
    const mime = ext === '.html' ? 'text/html; charset=utf-8'
               : ext === '.js'   ? 'application/javascript'
               : ext === '.css'  ? 'text/css'
               : 'application/octet-stream';

    res.writeHead(200, { 'Content-Type': mime });
    fs.createReadStream(filePath).pipe(res);
});

server.listen(PORT, '0.0.0.0', () => {
    console.log(`Front (Node.js) escuchando en http://0.0.0.0:${PORT}`);
    console.log(`Consumiendo API_Central en: ${API_CENTRAL_URL}`);
});
