FROM node:20-alpine

WORKDIR /app

COPY package.json ./
COPY packages ./packages
COPY services ./services
COPY scripts ./scripts

RUN npm install --workspaces --include-workspace-root

ARG SERVICE_NAME=order-service
ENV NODE_ENV=production

WORKDIR /app/services/${SERVICE_NAME}

CMD ["npm", "start"]

