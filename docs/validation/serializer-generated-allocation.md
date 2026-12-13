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

# Generated-message allocation on Protobuf 4.37.0

This report measures the allocation of generated-message writes and reads when the Protobuf 4 pin moves from 4.36.2 to 4.37.0, as [#200](https://github.com/flink-gcp/flink-datastream-protobuf/issues/200) and [#247](https://github.com/flink-gcp/flink-datastream-protobuf/issues/247) ask.
In the [1.0.0 benchmark report](serializer-benchmarks-v1.0.0.md#cross-format-encoding-costs), measured on JDK 17, generated-message `serialize` allocated 96 B/op more than DynamicMessage `serialize` of the same content in the scalar, text, and nested workloads, and [#175](https://github.com/flink-gcp/flink-datastream-protobuf/issues/175) attributed the difference to the code that protoc generates for the empty map field `attributes`.
One plan on a temporary GCE VM compares the two pins on JDK 21.
The measurement contract is [ADR-0004](../adr/0004-serializer-benchmarks.md); the comparison does not establish whole-job throughput or state compatibility.

## Change under test

The pin sets both the protobuf-java runtime and the protoc that generates the benchmark corpus's Java classes, so the two variants differ in both.
The library itself does not change: `benchmark-build` packages it with Protobuf 4 at the Flink floor, and both variants recorded the same library jar SHA-256, `41ab2e751adf0dfae6f2127267c66d28ebeea667c29664f69fe9c44d5794ca95`.

Protoc 4.37.0 carries [6127ee1](https://github.com/protocolbuffers/protobuf/commit/6127ee102c91b17a0312c39da922a4dc42d594bd), which fixes [protocolbuffers/protobuf#29660](https://github.com/protocolbuffers/protobuf/issues/29660): in the benchmark record, the generated `writeTo` and `getSerializedSize` now iterate the `attributes` map only when `getAttributesCount() > 0`.
The generated code differs in other places as well, including the builder's bit-field layout, the parse-exception handling, and the parsing of nested and packed fields, so this plan measures the whole pin change and does not attribute an allocation difference to one generated-code change.

## Method

The plan used the [temporary GCE procedure](../development.md#temporary-gce-execution) in project `flink-gcp`.
One `c3-standard-8` VM in `asia-northeast1-b` (Intel Xeon Platinum 8481C, Sapphire Rapids, 8 vCPUs, 32 GiB) ran image `ubuntu-2404-noble-amd64-v20261210`, kernel 7.0.0-1021-gcp, with Temurin 21.0.13.1 and Flink 2.3.1.
It recorded `TERMINATE` host maintenance and `NONE` as the only maintenance event, and passed the load gate before every build and measurement.
Each variant ran `just benchmark-build 2.3.1 4` and `just benchmark-measure run 2.3.1 4` on its tree, as each archive's `invocation.txt` records, which runs the ADR-0004 long-run protocol for every lane; each took about 5.8 hours and recorded 2,005 results.

| Plan | Source and base | Variants, in run order | Time (UTC) |
|---|---|---|---|
| `issue200-pb437-1` | `b6328c34b25aa42f3e626161891f58d09aa11833` | baseline, candidate | 2026-12-12, 03:30 to 15:18 |

The baseline moves `protobuf.version` back to 4.36.2 in `pom.xml` and the standalone example and in the capture check of `BaselineTool`; the candidate is the source commit unchanged, with 4.37.0.

Allocation is the five-fork mean of JMH's normalized allocation (`gc.alloc.rate.norm`), in bytes per operation, for the 400 cells with `deterministic=false` in each run, which leave out the one deterministic collections supplement.
DynamicMessage values are those of the `PROTOBUF_DYNAMIC` lane, which carry the serializer's own descriptors; the `PROTOBUF_DYNAMIC_FOREIGN` lane allocates the same on both pins in every cell apart from fork variation in its large reads.
Unless noted, the five forks of each cell that this report quotes allocate the same amount to the tenth of a byte.
A time comparison between the variants is the ratio of the geometric means of a lane's five fork times, candidate over baseline, with a pooled two-sample Student-t interval on the logarithms (8 degrees of freedom) and no Chill control, because the pin also changes the Chill lane's generated messages.
These intervals are per cell, without a simultaneous claim across cells.

## Results

### Generated and DynamicMessage serialize

The comparison that #200 names allocates the same on both pins:

| Workload | Generated, 4.36.2 | DynamicMessage, 4.36.2 | Generated, 4.37.0 | DynamicMessage, 4.37.0 |
|---|---:|---:|---:|---:|
| scalar | 53.1 | 53.1 | 53.1 | 53.1 |
| text | 1,861.1 | 1,861.1 | 1,861.1 | 1,861.1 |
| nested | 149.1 | 149.1 | 149.1 | 149.1 |

On JDK 21, generated `serialize` allocates as much as DynamicMessage `serialize` at both pins, so the 96 B/op difference of the 1.0.0 report is absent before the change as well as after it; the [1.1.0 report](serializer-benchmarks-v1.1.0.md#changes-since-the-100-candidate) measured the same equality on JDK 21 and 4.36.2.
The 1.0.0 report measured the difference on JDK 17, which this plan does not run, so it does not show whether 4.37.0 removes the difference there.
The Chill lane, which writes the same generated messages through Kryo, also allocates the same on both pins: 91.6, 3,539.6, and 211.6 B/op.
Text `serialize`, which the 1.1.0 report found to allocate in proportion to the string fields on Protobuf 4, allocates 1,861.1 B/op on both pins.

### Building and writing a new message

`buildAndSerialize` builds a new message for each operation and writes it, so the message's serialized size is computed in every operation.
Generated messages allocate 120 B/op less on 4.37.0 in the scalar, text, and nested workloads, and DynamicMessage values allocate the same apart from fork variation:

| Workload | Generated, 4.36.2 → 4.37.0 | DynamicMessage, 4.36.2 → 4.37.0 | Chill, 4.36.2 → 4.37.0 |
|---|---:|---:|---:|
| scalar | 453.1 → 333.1 | 631.8 → 631.8 | 491.6 → 371.6 |
| text | 3,381.1 → 3,261.1 | 3,574.2 → 3,551.8 | 5,059.6 → 4,939.6 |
| nested | 549.1 → 429.1 | 890.6 → 890.6 | 611.6 → 491.6 |
| collections | 1,797.1 → 1,872.3 | 6,759.8 → 6,759.8 | 2,391.3 → 2,616.9 |
| large | 66,190.4 → 65,948.8 | 66,236.6 → 66,247.8 | 131,665.5 → 131,545.5 |

The 120 B/op appears in both lanes that use generated messages and in no DynamicMessage cell, which fits the size computation that 4.37.0 guards, but these cells also run the builder code that protoc 4.37.0 generates differently, and the 4.37.0 runtime.
Generated `large` allocates 241.6 B/op less; its baseline forks varied from 66,156.8 to 66,212.8 B/op and its candidate forks allocated 65,948.8 each.
The `collections` means do not show a pin effect: generated forks allocated 1,797.1 B/op on 4.36.2 and 1,797.1 to 2,173.1 on 4.37.0, and Chill forks 2,343.3 to 2,463.3 and 2,463.3 to 2,719.3; the collections record has 16 map entries and does not reach the empty-map guard.
The DynamicMessage text and large means differ only by baseline forks: two text forks allocated 3,607.8 B/op and one large fork 66,191.8, where every other fork of the two pins allocated 3,551.8 and 66,247.8.

### Reading

Generated-message reads also allocate less on 4.37.0, and DynamicMessage reads allocate the same apart from fork variation:

| Workload | Generated `deserialize`, 4.36.2 → 4.37.0 | DynamicMessage `deserialize`, both pins |
|---|---:|---:|
| scalar | 351.8 → 263.8 | 834.4 |
| text | 4,103.8 → 4,015.8 | 4,634.4 |
| nested | 511.8 → 463.8 | 1,157.3 |
| collections | 3,799.8 → 3,631.8 | 9,522.4 |
| large | 65,964.1 → 65,876.1 | 66,480.3 → 66,489.9 |

Generated collections forks allocated 3,615.8 to 3,655.8 B/op on 4.37.0, and DynamicMessage large forks 66,470.7 or 66,494.7 on both pins.
Generated `deserializeReuse` allocates as `deserialize` does, except collections on 4.37.0 at 2,591.8 to 3,671.8 B/op across forks.
The Chill lane, whose copy and stream-copy operations also parse generated messages, allocates 48 to 232 B/op less in its scalar, text, nested, and large read and copy cells.
The read path of the generated code changed between the two protoc releases, but this report does not identify which change accounts for these differences.

### Other cells

Of the 400 cells with `deterministic=false` in each run, 327 allocate the same five-fork mean on both pins, and the deterministic collections supplement allocates 517.1 B/op on both.
The others are the differences above, Protobuf-lane cells whose forks vary on at least one pin, such as `collections` and `serializeSameInstance`, and differences of 3.2 to 35.2 B/op between the means of fork-varying cells in the Avro, POJO, Tuple, and Thrift lanes, which do not use protobuf-java.

### Time

Time comparisons between the two variants are not attributed to the pin.
The lanes that do not use protobuf-java, which run identical code in both variants, changed by 0.794 to 1.120 times between the two runs, and 17 of their 240 time intervals exclude 1.
The write and read cells of the Protobuf lanes changed by 0.81 to 1.04 times, within that range.
Native text `streamCopy`, which copies frame bytes without parsing a message, took 1.033 (1.028, 1.039) times as long, and native text `objectCopy`, which returns the immutable input, 1.065 (1.032, 1.099) times.
Both variants have the ADR-0004 native/Chill verdict `established` in all 40 cells.

## Limitations

The two variants ran sequentially on one VM over about 12 hours, so host drift between runs can affect times, as the section above records; the plan does not test whether host load affects allocation.
The plan runs only JDK 21 and only Protobuf 4, so it does not measure Protobuf 3, whose 3.25.x line does not carry the upstream change, and leaves the JDK 17 case of the 96 B/op difference unmeasured, as stated above.
Five forks per cell give limited information about cells whose allocation varies between forks.
The corpus and warm setup do not cover first-use costs, other Flink versions, or record shapes outside the five workloads; the 4.37.0 guard skips only empty map fields, so the generated code still iterates a map field that holds entries on every write.

## Retained evidence

The [data inventory](data/serializer-generated-allocation-v1.2.0/README.md) lists the two result archives, their checksums, and how to reconstruct each measured tree.
