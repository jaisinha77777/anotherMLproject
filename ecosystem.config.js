// PM2 supervisor — an alternative to Docker for keeping the primary alive.
//
//   npm i -g pm2
//   pm2 start ecosystem.config.js
//   pm2 save && pm2 startup     # restart on machine reboot
//
// IMPORTANT: exec_mode is "fork", instances is 1. The app already clusters
// across all cores itself (Node cluster), so PM2 must NOT also cluster it —
// it only needs to watch the single primary and restart it if it dies.
module.exports = {
  apps: [
    {
      name: 'rvcrypt',
      script: 'server.js',
      exec_mode: 'fork',
      instances: 1,
      max_restarts: 50,
      restart_delay: 1000,
      env: {
        PORT: 6613,
        // TRUST_PROXY: '1',   // set ONLY if a proxy you control sits in front
        // WORKERS: '4',       // defaults to CPU count
      },
    },
  ],
};
