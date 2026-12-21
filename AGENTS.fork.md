# Fork Guide

This fork adds the TelDrive backend and supporting VFS/core changes on top of upstream rclone. Upstream guidance in [AGENTS.md](AGENTS.md) applies unchanged; repository-wide guidance for the TelDrive project lives in the [root AGENTS.md](../AGENTS.md). This file keeps only rules specific to the fork.

- Keep `AGENTS.md`, `MANUAL.*` and `rclone.1` identical to upstream; fork rules belong here.
- Keep fork logic in fork-owned files where possible; change upstream files only where required and do not reformat upstream code.
- The TelDrive backend lives in `backend/teldrive/`. Besides its main file it has auxiliary feature files (`upload.go`, `trash.go`) and the helper subpackage `tdhash/`, which implements the 16 MiB BLAKE3 block/tree hash shared with the TelDrive server.
- The TelDrive website entry is the `/teldrive/` item in `docs/layouts/partials/navbar.html`.
