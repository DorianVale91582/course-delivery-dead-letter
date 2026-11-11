#!/bin/sh
set -eu

cargo test
cargo run --bin course_queue -- publish
cargo run --bin course_queue -- work
cargo run --bin course_queue -- dlq

