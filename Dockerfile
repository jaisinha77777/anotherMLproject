# RVCrypt — zero-dependency Node app, so the image is tiny.
FROM node:22-alpine

WORKDIR /app
COPY server.js ./

# Port is controlled by the PORT env var at runtime (docker-compose sets 6613;
# platforms like Render inject their own). The app reads process.env.PORT.
EXPOSE 6613

# Run as the built-in non-root user.
USER node

# Signal handling (SIGTERM -> graceful drain) is provided by `init: true` in
# docker-compose.yml.
CMD ["node", "server.js"]
