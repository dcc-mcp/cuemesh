set windows-shell := ["cmd.exe", "/d", "/c"]

shared_ui := "../auroraview-agent-ui"

default:
    @vx just --list

build:
    vx cargo build --release --locked

build-distribution:
    vx python scripts/build_distribution.py

build-python:
    vx uv build python --python "{{`vx python -c "import sys; print(sys.executable)"`}}"

build-python-wheel:
    vx uv build python --wheel --out-dir python/dist --python "{{`vx python -c "import sys; print(sys.executable)"`}}"

test: test-rust test-python

test-rust:
    vx cargo test --workspace --locked

test-daemon-takeover:
    vx cargo test --locked -p cuemesh-cli -- --test-threads=1
    vx python -B tests/e2e/daemon-takeover.py

check-ci-plan:
    vx python -m unittest tests.test_ci_plan -v

check-crate-boundaries:
    vx python -m unittest tests.test_crate_boundaries -v
    vx python scripts/check_crate_boundaries.py

check-rust-targets:
    vx cargo check --locked --workspace --all-targets

test-python:
    vx uv run --project python --locked --python "{{`vx python -c "import sys; print(sys.executable)"`}}" python -m unittest discover -s python/tests -v

[working-directory: "python"]
test-wechat-state:
    vx python -B -m unittest discover -s tests -p test_wechat_state.py -v

# Use a prebuilt CueMesh and disposable loopback fixtures.
test-channel-isolation binary: test-wechat-state
    vx python -I -B tests/e2e/channel-isolation.py --binary "{{binary}}"

check-manifests:
    vx cargo run --locked --bin cuemesh -- check --dir examples/cuemesh

dev:
    vx cargo run --locked --bin cuemesh -- serve --mode local --bind 127.0.0.1:7474 --dir examples/cuemesh --database data/cuemesh.db

install-web:
    vx npm ci --prefix "{{shared_ui}}" --ignore-scripts
    vx node "{{shared_ui}}/node_modules/typescript/bin/tsc" --project "{{shared_ui}}/tsconfig.json"
    vx npm ci --prefix web/chat --install-links --ignore-scripts

[working-directory: "web/chat"]
build-web:
    vx node --run build

[working-directory: "web/chat"]
preview-web:
    vx node --run preview

install-e2e:
    vx npm ci --prefix tests/e2e --ignore-scripts

install-chromium *options:
    vx node tests/e2e/node_modules/playwright/cli.js install {{options}} chromium

test-container:
    vx node tests/e2e/run.mjs

audit-web:
    vx npm audit --prefix web/chat --omit=dev --audit-level=high
