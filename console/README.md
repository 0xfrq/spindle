# Spindle Console

React + TypeScript + Vite console for Spindle. See [`../docs/console.md`](../docs/console.md) for the
design notes and verification log. **Status: draft without direction** (built without an interactive
design brief; dials ENERGY 1 / RHYTHM 1 / MOTION 1).

```bash
npm install
npm run dev       # http://localhost:5173, proxies /api to VITE_DEV_API_TARGET (default http://localhost:8080)
npm run build     # type check + production build into dist/
```

In development the API must allow plain-HTTP cookies (`SPINDLE_COOKIE_SECURE=false`) and CORS is not
needed because Vite proxies the API on the same origin. In production the bundled nginx template serves
`dist/` and proxies `/api/` to `SPINDLE_API_UPSTREAM` with buffering disabled for SSE.
