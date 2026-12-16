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

Run one target from the **repository root** (so `crates/...` seed paths resolve)
using fail-fast commands:

1. `responses_stream`

```sh
mkdir -p fuzz/corpus/responses_stream && \
  cp crates/symbiotic-model/src/responses_tests/check_answer.sse fuzz/corpus/responses_stream/ && \
  test -s fuzz/corpus/responses_stream/check_answer.sse && \
  cargo fuzz run --release responses_stream fuzz/corpus/responses_stream -- -max_total_time=300
```

2. `harness_protocol`

```sh
mkdir -p fuzz/corpus/harness_protocol && \
  cp crates/symbiotic-harness/testdata/edit_seed.json fuzz/corpus/harness_protocol/ && \
  test -s fuzz/corpus/harness_protocol/edit_seed.json && \
  cargo fuzz run --release harness_protocol fuzz/corpus/harness_protocol -- -max_total_time=300
```

Exit `0` with no files created under `fuzz/artifacts/<target>/` confirms a clean
300 s run; any non-zero exit or `fuzz/artifacts/<target>/crash-*` artifact must be
reproduced and promoted to a regression unit test before merging.
