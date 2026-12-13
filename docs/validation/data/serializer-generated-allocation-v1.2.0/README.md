<!--
Copyright 2026 The flink-gcp authors

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# Retained generated-allocation evidence

These archives preserve the measurements behind the [generated-allocation report](../../serializer-generated-allocation.md), from GCE plan `issue200-pb437-1`.
They contain measurement data and provenance, with no compiled library, generated Java, or automation scripts.

| Archive | SHA-256 | Bytes |
|---|---|---:|
| [issue200-pb437-1-protobuf-4-baseline.tar.gz](issue200-pb437-1-protobuf-4-baseline.tar.gz) | `36a90cf481899c93000d0cbd96cefe99b630ff67d9a750657f77db4e7c720f9d` | 1576730 |
| [issue200-pb437-1-protobuf-4-candidate.tar.gz](issue200-pb437-1-protobuf-4-candidate.tar.gz) | `6fe4c4349c900c7a9ae89e0f29bff61275946876c94f6265964757e2c2d475d4` | 1578105 |

Each archive holds one variant's 2,005 JMH JSON results and logs, the completed inventory, support properties, `manifest.properties`, dependency hashes, `measurements.csv`, `parity.csv`, and `dynamic.csv`, under a `protobuf-4/` prefix.
It also holds the GCE run records: `vm-manifest.txt`, `maintenance-events.log`, the two load-gate logs, the build and console logs, the invocation, the start and end times, `source-base.txt`, and `measurement-source.patch`.
`parity.csv` contains the ADR-0004 native/Chill intervals and `dynamic.csv` the descriptive DynamicMessage ratios; the report's allocation values are the five-fork means of the `deterministic=false` rows of `measurements.csv`.

The results name source commit and base `b6328c34b25aa42f3e626161891f58d09aa11833`, the merge of pull request #251 on `main`, which moved the Protobuf 4 pin to 4.37.0.
The candidate's `measurement-source.patch` is empty, so its measured tree is that commit unchanged; the baseline's is the variant patch that sets protobuf-java and protoc back to 4.36.2, and `git apply` on the base reconstructs that tree.
The first line of `classpath-sha256.txt` records the library jar, which is the same in both variants, and the dependency lines record protobuf-java 4.36.2 or 4.37.0.
The merged tree differs from the candidate tree outside the measured code: it adds the `main` commits merged after the base, including test and tooling changes for retained bundles, and this directory, the report, and the guide entries that name them.
The VM paths under `/srv/benchmark` contain no operator account names, and no path substitution was applied.
The archives are normalized POSIX ustar in single-stream gzip, with zero owner IDs and timestamps and empty owner names; member contents are the bytes collected from the VM, which the evidence gate checked after collection.

From the repository root, run `just benchmark-evidence-repository <new-output-directory>` to inspect these archives and retain member inventories and checksums.
After human review, verify a hash with `shasum -a 256 <archive>` and extract into a new temporary directory.
