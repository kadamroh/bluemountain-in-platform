FROM node:20-alpine AS builder

WORKDIR /app

COPY package.json ./

COPY tsconfig.json ./

COPY . .

RUN npm install --production --silent

RUN npm install -y typescript

RUN npm run prepublishOnly