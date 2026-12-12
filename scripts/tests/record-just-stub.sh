#!/usr/bin/env bash
# Copyright 2026 The flink-gcp authors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Stands in for `just` in the workflow tests: appends one argument per line and a separator to
# $STUB_CALLS, prints $STUB_STDOUT when it is set, then exits with $STUB_EXIT.
set -euo pipefail
{ printf '%s\n' "$@"; printf '%s\n' '----'; } >> "$STUB_CALLS"
if [[ -n "${STUB_STDOUT+set}" ]]; then
  printf '%s\n' "$STUB_STDOUT"
fi
exit "${STUB_EXIT:-0}"
