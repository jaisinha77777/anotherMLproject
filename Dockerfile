# RVCrypt — zero-dependency Node app, so the image is tiny.
FROM node:22-alpine

WORKDIR /app
COPY server.js ./

ENV PORT=6613
EXPOSE 6613

# Run as the built-in non-root user.
USER node

# Signal handling (SIGTERM -> graceful drain) is provided by `init: true` in
# docker-compose.yml.
CMD ["node", "server.js"]
