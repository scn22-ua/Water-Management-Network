FROM node:20-alpine

WORKDIR /app

# openssl genera el certificado HTTPS autofirmado si no existe en /app/certs
RUN apk add --no-cache openssl

COPY package.json .
COPY server.js .
COPY public ./public

EXPOSE 8080

CMD ["node", "server.js"]
