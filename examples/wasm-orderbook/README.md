# React order book with a Rust WASM engine

The Rust engine ranks bids in a `ReactiveCollection` and exposes its committed balance, best bid and desk note through `WireScope`. The React client hydrates those values, subscribes through `@zwire/react`, and holds the reservation in a component-owned optimistic layer from `@zwire/react/tx` (`useOptimisticLayer`).

1. Choose **Reserve 150**. The available balance changes from 1,000 to 850 in a TypeScript optimistic layer.
2. Choose **Apply market update**. Rust raises the best bid to 125 and credits 500 in one batch. The displayed balance becomes 1,350 while the reservation is active.
3. Choose **Release reservation**. The balance returns to the new committed value of 1,500.
4. Enter a desk note and choose **Save in Rust**. The acknowledgement reads the value from the Rust engine.

## Run

From the repository root, install the pinned toolchains, the JS dependencies and the matching wasm-bindgen CLI:

```sh
pnpm install --frozen-lockfile --ignore-scripts
(cd rust && rustup target add wasm32-unknown-unknown && cargo install wasm-bindgen-cli --version 0.2.130 --locked)
mise run test:wasm
python3 -m http.server 8080 --bind 127.0.0.1 --directory examples/wasm-orderbook/dist
```

Open `http://127.0.0.1:8080`. The test instantiates the same compiled WASM and bundled React view and drives the four interactions above.

## Inspect a transaction

The example mounts `mountDevtools` before creating the frontend signals. Select **Balance** after the first two steps. Its effective value is 1,350 and its committed value is 1,500. Follow the arrows to **Buying power** to see how many lots the balance covers at the best bid. Click a timeline bar to freeze that interval, then filter by **Compute** or **Write**. Resume to see subsequent updates. This demo opts into value recording, including desk notes. Use sample data.

## Compare delivery costs

After `mise run test:wasm`, run `mise exec -- node examples/wasm-orderbook/bench.mjs`. It compares the direct sink with the notification fallback using the same release WASM module, alternating order over four warm-up rounds and 15 measured rounds of 5,000 market updates per path. Each update changes both keyed state and a collection. The output reports median and quartiles in microseconds per update, including engine work and client synchronization. React rendering, connection setup and DevTools are excluded.

The smoke test checks public bridge calls separately. With both channels bound, one update uses two callbacks in both modes. The fallback also makes four queue reads. Direct delivery makes none. These counts exclude the domain command and internal wasm-bindgen operations.
