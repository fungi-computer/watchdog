# @fungi.computer/watchdog

## 0.5.1

### Patch Changes

- Changes since 0.5.0:

  - fix(readmes): commands that work and claims that are true
  - fix(watchdog): fix README links and directions

- Updated dependencies
- Updated dependencies
  - @fungi.computer/almanac@0.2.5
  - @fungi.computer/cairn@0.1.3

## 0.5.0

### Minor Changes

- Changes since 0.4.5:

  - fix(deps): update undici, the MCP server, Wrangler, semver and smol-toml
  - feat(agents): send a waiting message now

## 0.4.5

### Patch Changes

- Changes since 0.4.4:

  - fix(agents): leave an open summary to its own message after a restart
  - fix(agents): keep an answered message finished after a restart
  - fix(chat): save text that was cut inside an emoji

## 0.4.4

### Patch Changes

- Changes since 0.4.3:

  - fix(watchdog): keep what a failed drain's execution failed with

## 0.4.3

### Patch Changes

- Updated dependencies
  - @fungi.computer/almanac@0.2.4

## 0.4.2

### Patch Changes

- Changes since 0.4.1:

  - fix(tooling): pack each package once for every stranger proof

- Updated dependencies
- Updated dependencies
  - @fungi.computer/almanac@0.2.3
  - @fungi.computer/cairn@0.1.2

## 0.4.1

### Patch Changes

- Changes since 0.4.0:

  - fix(watchdog): abort timed-out capacity probes

## 0.4.0

### Minor Changes

- Changes since 0.3.0:

  - fix(watchdog): reject oversized waiters and time out liveness probes
  - fix(watchdog): recover policy growth across failed and abandoned arms
  - fix(watchdog): close capacity hold review gaps
  - fix(watchdog): tree-shake unused capacity admission
  - fix(watchdog): fence wake intent during empty capacity admission
  - feat(watchdog): add durable weighted capacity holds

## 0.2.9

### Patch Changes

- Changes since 0.2.8:

  - fix(watchdog): never hold an aborted tick on its execution's cleanup
  - fix(watchdog): hand a closing tick's job back after a deferred stop
  - fix(watchdog): stop a cancelled run in the event that runs its tick

## 0.2.8

### Patch Changes

- Changes since 0.2.7:

  - fix(watchdog): treat an interrupted pending tick as drained on close

## 0.2.7

### Patch Changes

- Changes since 0.2.6:

  - perf(watchdog): select postgres queue heads once per claim and wake

## 0.2.6

### Patch Changes

- Changes since 0.2.5:

  - fix(watchdog): back off failing wake sources and repair joined deliveries
  - fix: complete shared wake contracts and native fixture ports

## 0.2.5

### Patch Changes

- Updated dependencies
  - @fungi.computer/almanac@0.2.2

## 0.2.4

### Patch Changes

- Changes since 0.2.3:

  - fix(watchdog): keep immediate intent armed during a durable wake pass
  - fix(agents): settle interrupted turns and show progress

## 0.2.3

### Patch Changes

- Changes since 0.2.2:

  - fix(watchdog): rearm expired durable alarms in the future

## 0.2.2

### Patch Changes

- Changes since 0.2.1:

  - fix(watchdog): reconcile alarms after completed drains
  - fix(watchdog): retain compound durable wake causes
  - fix(watchdog): share durable alarm ownership

## 0.2.1

### Patch Changes

- Changes since 0.2.0:

  - fix(hub): correct restore and promotion docs, rate-limit pending log
  - perf(hub): open the desktop faster after a Team has been idle

## 0.2.0

### Minor Changes

- Changes since 0.1.9:

  - fix(watchdog): select settled d1 jobs before bounding a purge
  - feat(billing): preserve daily totals when retiring old settled turns

## 0.1.9

### Patch Changes

- Changes since 0.1.8:

  - fix(hub): defer held App deliveries through Watchdog and Post, not
    Watchdog's table

## 0.1.8

### Patch Changes

- Changes since 0.1.7:

  - fix(hub): bound team renewal and receipt history

## 0.1.7

### Patch Changes

- Updated dependencies
  - @fungi.computer/cairn@0.1.1

## 0.1.6

### Patch Changes

- Changes since 0.1.5:

  - perf(watchdog): verify a shared database's schema once, not once per runtime

## 0.1.5

### Patch Changes

- Changes since 0.1.4:

  - fix(watchdog): let concurrent Postgres claimers skip a job another is taking

## 0.1.4

### Patch Changes

- Changes since 0.1.3:

  - fix(watchdog): read the transaction flag through a call so lint sees it
    change
  - fix(watchdog): surface the original error when SQLite already rolled back
  - fix(watchdog): roll back a commit SQLite refuses as busy

## 0.1.3

### Patch Changes

- Changes since 0.1.2:

  - fix(docs): build each package before its own docs check

## 0.1.2

### Patch Changes

- Changes since 0.1.1:

  - fix(docs): build mycelium and watchdog before their docs check and drop
    in-page README anchors

## 0.1.1

### Patch Changes

- Changes since 0.1.0:

  - fix(durability): give Watchdog delivery and timer readiness
  - fix(durability): preserve retry decisions and drain ownership across restart
  - fix(watchdog): retain execution decisions across settlement failures

## 0.1.0

### Minor Changes

- Changes since 0.0.1:

  - feat(stranger): typecheck each public entry in its own environment

### Patch Changes

- Updated dependencies
  - @fungi.computer/cairn@0.1.0

## 0.0.1

### Patch Changes

- Inaugural public release of @fungi.computer/watchdog.
- Updated dependencies
  - @fungi.computer/cairn@0.0.1
