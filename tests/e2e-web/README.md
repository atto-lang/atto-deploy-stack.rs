# Operator console, end to end

Playwright opens the real `atto-control-plane` binary in Chromium, Firefox and WebKit. `runtime.mjs` is a
small pretend runtime that answers the control plane and records every command it receives.

```bash
npm ci
npm run install:browsers
npm test
```

`ATTO_E2E_BROWSERS=chromium npm test` uses one browser. Tests marked `todo` describe known bugs: they run and
are reported without failing the suite. Remove the mark once the bug is fixed.
