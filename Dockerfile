FROM node:26.13.1-alpine AS runtime
WORKDIR /app
LABEL org.opencontainers.image.title="agy stream proxy" \
      org.opencontainers.image.description="Local SSE filter proxy for Antigravity CLI and Bonzai"
COPY --link --chown=1000:1000 package.json proxy.mjs ./
USER node
ENV NODE_ENV=production LISTEN_HOST=0.0.0.0 PORT=8080
EXPOSE 8080
CMD ["node", "proxy.mjs"]
