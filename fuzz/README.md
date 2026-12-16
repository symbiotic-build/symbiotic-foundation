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

1. Verify you are in the repository root (expected result: command exits `0` because `Cargo.toml` exists):

```sh
test -f Cargo.toml
```

2. Create the corpus directory (expected result: empty or existing `fuzz/corpus/responses_stream` directory exists):

```sh
mkdir -p fuzz/corpus/responses_stream
```

3. Stage the tracked SSE fixture (expected result: `fuzz/corpus/responses_stream/check_answer.sse` is copied):

```sh
cp crates/symbiotic-model/src/responses_tests/check_answer.sse fuzz/corpus/responses_stream/
```

4. Verify the staged seed is non-empty (expected result: command exits `0` confirming size `> 0` bytes):

```sh
test -s fuzz/corpus/responses_stream/check_answer.sse
```

5. Run the 300 s fuzz campaign gated on the non-empty seed check (expected result: follows the clean completion criterion in [Interpreting exits and failures](#interpreting-exits-and-failures)):

```sh
test -s fuzz/corpus/responses_stream/check_answer.sse && \
  cargo fuzz run --release responses_stream fuzz/corpus/responses_stream -- -max_total_time=300
```

## `harness_protocol`

1. Verify you are in the repository root (expected result: command exits `0` because `Cargo.toml` exists):

```sh
test -f Cargo.toml
```

2. Create the corpus directory (expected result: empty or existing `fuzz/corpus/harness_protocol` directory exists):

```sh
mkdir -p fuzz/corpus/harness_protocol
```

3. Stage the tracked MCP edit fixture (expected result: `fuzz/corpus/harness_protocol/edit_seed.json` is copied):

```sh
cp crates/symbiotic-harness/testdata/edit_seed.json fuzz/corpus/harness_protocol/
```

4. Verify the staged seed is non-empty (expected result: command exits `0` confirming size `> 0` bytes):

```sh
test -s fuzz/corpus/harness_protocol/edit_seed.json
```

5. Run the 300 s fuzz campaign gated on the non-empty seed check (expected result: follows the clean completion criterion in [Interpreting exits and failures](#interpreting-exits-and-failures)):

```sh
test -s fuzz/corpus/harness_protocol/edit_seed.json && \
  cargo fuzz run --release harness_protocol fuzz/corpus/harness_protocol -- -max_total_time=300
```

## Interpreting exits and failures

- **Preparation, seed-check, or build/launch error:** If any step fails before fuzzing runs (missing `Cargo.toml`, missing seed, or `cargo fuzz` build failure), repair the setup or build error and rerun from step 1; do not treat setup or build errors as parser regressions.
- **Clean 300 s completion:** `cargo fuzz run` exits `0` and writes no new artifact files under `fuzz/artifacts/<target>/` during the current run.
- **Reproduced target defect:** Any non-zero exit from a running fuzz target or any reproduced LibFuzzer defect — regardless of artifact filename (for example `crash-*`, `timeout-*`, `oom-*`, `leak-*`, or another artifact written under `fuzz/artifacts/<target>/`), qualified by the runner diagnostic and reproduced behavior — must be reproduced and promoted into a regression unit test in the crate that owns the parser before merging.
