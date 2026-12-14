# --- ETAPA BASE GLOBAL ---
FROM node:22-alpine AS base
WORKDIR /usr/src/app

# --- ETAPA APP 1 ---
FROM base AS main_api
# Copia os ficheiros específicos da App 1
COPY src/api_principal/package*.json ./
RUN npm install --only=production
COPY src/api_principal/ .
EXPOSE 3000
CMD ["node", "index.js"]

# --- ETAPA APP 2 ---
FROM base AS catalog
# Copia os ficheiros específicos da App 2
COPY src/catalog/package*.json ./
RUN npm install --only=production
COPY src/catalog/ .
EXPOSE 3010
CMD ["node", "index.js"]

# --- ETAPA APP 3 ---
FROM base AS order
COPY src/order/package*.json ./
RUN npm install --only=production
COPY src/order/ .
EXPOSE 3020
CMD ["node", "index.js"]

# --- Etapa Notification ---
FROM base AS notification
COPY src/notification/package*.json ./
RUN npm install --only=production
COPY src/notification/ ./
EXPOSE 3030
CMD ["node", "index.js"]

# --- Etapa Payment ---
FROM base AS payment
COPY src/payment/package*.json ./
RUN npm install --only=production
COPY src/payment/ ./
EXPOSE 3040
CMD ["node", "index.js"]

# --- Etapa Inventory ---
FROM base AS inventory
COPY src/inventory/package*.json ./
RUN npm install --only=production
COPY src/inventory/ ./
EXPOSE 3050
CMD ["node", "index.js"]
