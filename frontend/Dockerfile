# ─────────────────────────────────────────────────────────────────────────────
# Stage 1 — build the static React bundle
# ─────────────────────────────────────────────────────────────────────────────
FROM node:18-alpine AS build

WORKDIR /app

# Install dependencies first for better layer caching
COPY package.json ./
RUN npm install --no-audit --no-fund

COPY . .

# CRA reads REACT_APP_* vars at *build* time and inlines them into the bundle.
# Override at build time with:  docker build --build-arg REACT_APP_API_BASE_URL=...
ARG REACT_APP_API_BASE_URL=http://localhost:8000
ENV REACT_APP_API_BASE_URL=$REACT_APP_API_BASE_URL

RUN npm run build

# ─────────────────────────────────────────────────────────────────────────────
# Stage 2 — serve the bundle with nginx as a non-root user
# ─────────────────────────────────────────────────────────────────────────────
FROM nginx:1.25-alpine

# nginx:alpine already ships an "nginx" user/group (uid/gid 101); reuse it
# instead of creating a new one, and give it ownership of the paths it
# needs to write to at runtime.
RUN rm -rf /usr/share/nginx/html/* \
    && rm /etc/nginx/conf.d/default.conf

COPY nginx.conf /etc/nginx/conf.d/default.conf
COPY --from=build /app/build /usr/share/nginx/html

# nginx needs to write its pid file and runtime caches; on a read-only
# root filesystem these directories still need to be owned by the
# unprivileged user that will run the master process.
RUN touch /var/run/nginx.pid \
    && chown -R nginx:nginx \
        /usr/share/nginx/html \
        /var/cache/nginx \
        /var/run/nginx.pid \
        /etc/nginx/conf.d

USER nginx

EXPOSE 80

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD wget -qO- http://127.0.0.1:80/ || exit 1

CMD ["nginx", "-g", "daemon off;"]
