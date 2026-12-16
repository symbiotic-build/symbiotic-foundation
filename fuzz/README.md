# Fuzz targets

Coverage-guided fuzzing of entry points that parse untrusted input, with
[cargo-fuzz](https://github.com/rust-fuzz/cargo-fuzz) on the pinned nightly toolchain.
A crash becomes a regression test in the crate that owns the parser.

- `responses_stream`: provider bytes through `symbiotic_model::item_stream::ResponsesAdapter`
  and `symbiotic_model::responses::FunctionCall::from_item`.

- `agent_call`: model-controlled tool argument decoding and report validation through
  `symbiotic_agent::fuzz_call`, using temporary files and in-memory notes.

- `harness_protocol`: chunked `/agent/streams/harness` NDJSON codec, `McpRelay` body decoder,
  native CLI/ACP line parsers (`decode_acp_line`, `agy_print`, `claude`, `codex`), `WorkspaceJail`
  path checks, `parse_run_command_args`, and `WorkerMcpServer::handle_rpc` (with seeded `seed.txt`).

Run a target from the **repository root** (so `crates/...` seed paths resolve)
using the numbered fail-fast procedure for that target below:

## `responses_stream`

1. Verify you are in the repository root and create the corpus directory (result: empty or existing `fuzz/corpus/responses_stream` directory):

```sh
test -f Cargo.toml && mkdir -p fuzz/corpus/responses_stream
```

2. Stage the tracked SSE fixture and verify it is non-empty (result: `fuzz/corpus/responses_stream/check_answer.sse` exists with `> 0` bytes):

```sh
cp crates/symbiotic-model/src/responses_tests/check_answer.sse fuzz/corpus/responses_stream/ && \
  test -s fuzz/corpus/responses_stream/check_answer.sse
```

3. Run the 300 s fuzz campaign after verifying the seed check succeeded (result: exit `0` with no new files under `fuzz/artifacts/responses_stream/` confirms a clean run):

```sh
test -s fuzz/corpus/responses_stream/check_answer.sse && \
  cargo fuzz run --release responses_stream fuzz/corpus/responses_stream -- -max_total_time=300
```

## `harness_protocol`

1. Verify you are in the repository root and create the corpus directory (result: empty or existing `fuzz/corpus/harness_protocol` directory):

```sh
test -f Cargo.toml && mkdir -p fuzz/corpus/harness_protocol
```

2. Stage the tracked MCP edit fixture and verify it is non-empty (result: `fuzz/corpus/harness_protocol/edit_seed.json` exists with `> 0` bytes):

```sh
cp crates/symbiotic-harness/testdata/edit_seed.json fuzz/corpus/harness_protocol/ && \
  test -s fuzz/corpus/harness_protocol/edit_seed.json
```

3. Run the 300 s fuzz campaign after verifying the seed check succeeded (result: exit `0` with no new files under `fuzz/artifacts/harness_protocol/` confirms a clean run):

```sh
test -s fuzz/corpus/harness_protocol/edit_seed.json && \
  cargo fuzz run --release harness_protocol fuzz/corpus/harness_protocol -- -max_total_time=300
```

## Interpreting exits and failures

- **Preparation, seed-check, or build/launch error:** If any step fails before fuzzing runs (missing `Cargo.toml`, missing seed, or `cargo fuzz` build failure), repair the setup or build error and rerun from step 1; do not treat setup or build errors as parser regressions.
- **Clean 300 s completion:** `cargo fuzz run` exits `0` and leaves no crash artifacts in `fuzz/artifacts/<target>/`.
- **Reproduced target crash:** Only a crash artifact written under `fuzz/artifacts/<target>/crash-*` is a fuzz regression that must be reproduced and promoted into a regression unit test in the crate that owns the parser before merging.
