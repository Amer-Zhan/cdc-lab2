# Notes

Team: Dauletbayev Amirzhan (IT-2404), individual submission. Part 6 is included as the solo bonus.

**How to run my image:** From the root of the cloned fork, check out the published commit and run:
```bash
IMAGE="ghcr.io/amer-zhan/cdc-lab2:$(git rev-parse HEAD)"
docker pull "$IMAGE"
IMAGE="$IMAGE" docker compose up -d
curl http://localhost:8001/health
IMAGE="$IMAGE" docker compose down
```
Run the full lab suite with `./test.sh`.

**One design decision and why:** I use a separate FIFO outbox and worker for every peer. The HTTP handler updates local state while holding a lock, queues immutable events, and replies without waiting for remote nodes. A failed channel retries the same event ID, while the receiver ignores duplicates. Chat delivery uses the sender's prior seen-counts, distinct from the event vector clock. Store writes use a per-key vector and retain concurrent versions. The FIFO channels also guarantee that a snapshot marker cannot overtake earlier transfers, so recorded balances plus in-flight money equal 3000.

**One bug I had, how I found it, and a link to the commit that fixed it:** An extra HTTP test sent a PUT with `"context": null`. The handler disconnected because it called `items()` on None instead of rejecting the input. I added validation for JSON objects, chat text and nonnegative integer vector counters; a repeat test returned HTTP 400 and left the store unchanged. [Fix commit](https://github.com/Amer-Zhan/cdc-lab2/commit/e0dbe23b3208d2b0dce116d782795575cc5a342c).
