---
title: Quickstart
weight: 10
---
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

# Run a native Protobuf DataStream job

Run the standalone [application example]({{< param BookRepo >}}/blob/main/examples/datastream/pom.xml) against a local build of the library, installed into an isolated Maven repository, or against the [published library](#run-against-the-published-library).
Maven Central publishes `1.1.0` for Flink 2.2 and 2.3 and `1.1.0-1.20` for Flink 1.20 LTS.

## Build the development artifact

Install [mise](https://mise.jdx.dev/), then clone this repository.
`mise install` provides Temurin 21 for the build, and Python 3.14 and uv for the recipe's standard-library checks.
Run these commands from its root:

```sh
mise trust
mise install
example_repo="$(mktemp -d /tmp/protobuf-example-maven.XXXXXX)"
mise x -- just examples-verify 2.3.1 4 "$example_repo"
```

Keep `example_repo` set for the following commands in the same shell.
The recipe builds the Flink 2.x library with Protobuf 4 at its 2.3.1 compile floor, installs it locally, and compiles and tests the independent application against that jar.
It also packages the application, launches all four entrypoints using the packaged classes, and checks the Maven launch commands below.
It needs neither a running Flink cluster nor Docker.
Initial dependency downloads require network access.

The application uses the normal Maven dependency:

```xml
<dependency>
    <groupId>io.github.flink-gcp</groupId>
    <artifactId>flink-datastream-protobuf</artifactId>
    <version>${protobuf.integration.version}</version>
</dependency>
```

The example POM currently sets `protobuf.integration.version` to `1.2.0-SNAPSHOT`.
The library declares Flink core and `protobuf-java` as provided dependencies, so the application explicitly supplies its Flink dependencies and Protobuf runtime.
The example also generates its own [Event message]({{< param BookRepo >}}/blob/main/examples/datastream/src/main/proto/event.proto) using the matching protoc version.
It does not import this repository's test messages or source directories.

Both development Flink adapter builds currently use the same SNAPSHOT coordinates.
Use a separate Maven repository for each adapter/Protobuf-major combination; the recipe rejects reuse across those combinations.
A SNAPSHOT version alone does not identify the writer of saved state: retain the exact source revision, jar checksum, schema, and runtime versions when keeping development state.
See [development baselines]({{< param BookRepo >}}/blob/main/docs/validation/development-baselines.md).

## Run explicit type selection

```sh
mise x -- ./mvnw -ntp -f examples/datastream/pom.xml \
  "-Dmaven.repo.local=$example_repo" exec:exec@explicit
```

The result includes `alice:3` and `bob:8`; task prefixes and output order can vary.
The linked [explicit example]({{< param BookRepo >}}/blob/main/examples/datastream/src/main/java/io/github/flink/gcp/protobuf/examples/ExplicitExample.java) contains the imports for the snippets below.

`Event` is generated from the example's `event.proto`; replace its import with the generated message class from the application.
The example disables generic types before creating the environment:

{{< example "ExplicitExample#explicit-configuration" >}}

It supplies native type information to the source:

{{< example "ExplicitExample#explicit-source" >}}

The transformation declares the same native output type:

{{< example "ExplicitExample#explicit-returns" >}}

See [ExplicitExample.java]({{< param BookRepo >}}/blob/main/examples/datastream/src/main/java/io/github/flink/gcp/protobuf/examples/ExplicitExample.java) for the complete executable entrypoint, including environment creation.
The library has no internal Kryo fallback.
Flink can select its own generic serializer when native integration is absent; disabling generic types makes that accidental selection fail.

## Run registration and state examples

Run the factory example; its Maven execution passes the directory containing the supplied `config.yaml`:

```sh
mise x -- ./mvnw -ntp -f examples/datastream/pom.xml \
  "-Dmaven.repo.local=$example_repo" \
  exec:exec@registered
```

The result includes `alice:2` and `bob:7`.
The Maven executions use `exec:exec` to launch a separate JVM with the application classpath, avoiding the in-process `exec:java` classloader.
Each command launches a fresh JVM; factory registration is process-global.
The [usage guide]({{< relref "docs/usage#factory-registration" >}}) explains registration timing and nested types.

Run the state example:

```sh
mise x -- ./mvnw -ntp -f examples/datastream/pom.xml \
  "-Dmaven.repo.local=$example_repo" \
  exec:exec@stateful
```

The result includes `alice:2:0`, `alice:5:2`, `alice:9:3`, and `bob:7:0`.
Each record contains the account, running total, and previous event amount for that account.
This bounded job demonstrates ValueState and MapState values; it is not a checkpoint/savepoint recovery test.
See [state and recovery]({{< relref "docs/usage#state-and-recovery" >}}) for persistent-state usage and the separate recovery evidence.

Run the DynamicMessage example, which builds its descriptor from a descriptor set in the application jar instead of using the generated class:

```sh
mise x -- ./mvnw -ntp -f examples/datastream/pom.xml \
  "-Dmaven.repo.local=$example_repo" \
  exec:exec@dynamic
```

The result includes `alice:2`, `alice:5`, `alice:9`, and `bob:7`, the running total for each account.
See [DynamicMessage values]({{< relref "docs/dynamic-messages" >}}) for the descriptor, type information, and field-access rules that it follows.

## Submit the packaged application

The verified application jar is `examples/datastream/target/example-job.jar`.
It contains the example classes, generated Event, the Event descriptor set `event.pb`, library, and unrelocated Protobuf runtime.
It excludes Flink classes, which the matching Flink distribution supplies.
Submit the explicit example to a running Flink 2.3.1 cluster with:

```sh
"$FLINK_HOME/bin/flink" run examples/datastream/target/example-job.jar
```

Use `-c io.github.flink.gcp.protobuf.examples.StatefulExample` for the state entrypoint and `-c io.github.flink.gcp.protobuf.examples.DynamicExample` for the DynamicMessage entrypoint.
For the registration entrypoint, use `-c io.github.flink.gcp.protobuf.examples.RegisteredExample` and pass `examples/datastream/config` after the jar path; that directory must be available where the entrypoint executes.
Avoid supplying a second, conflicting Protobuf runtime through the cluster classpath.
The tests launch the packaged entrypoints locally with Flink dependencies; they do not deploy a remote cluster.

## Select another tested runtime

| Flink | JDK | Matching protoc and protobuf-java |
|---|---|---|
| 2.3.1 and 2.4.0 | 17, 21 | 4.37.1 or 3.25.9 |
| 1.20.6 | 17 | 4.37.1 or 3.25.9 |

The library verifies Flink 1.20 on JDK 17 only; `mise x java@temurin-17` selects it in place of the default JDK 21.
For example, use a new repository to verify Flink 1.20 with Protobuf 3:

```sh
lts_repo="$(mktemp -d /tmp/protobuf-example-lts.XXXXXX)"
mise x java@temurin-17 just -- just examples-verify 1.20.6 3 "$lts_repo"
mise x java@temurin-17 -- ./mvnw -ntp -f examples/datastream/pom.xml \
  "-Dmaven.repo.local=$lts_repo" -Dflink.version=1.20.6 \
  -Dprotobuf.version=3.25.9 exec:exec@explicit
```

Keep the same version overrides when running the other entrypoints.
Clean and rebuild when switching runtime/gencode combinations; the recipe does this for both projects.
The recipe always compiles the library with Protobuf 4: a 1.20 library for LTS, and a floor-built 2.x library for either supported 2.x consumer runtime.
A Protobuf 3 application therefore runs the same library jar as a Protobuf 4 application.
Mixed generated-code/runtime pairs and cross-version state restoration are outside this verification.

## Run against the published library

The application resolves the library by its Maven coordinates, so it runs against the published library without a source or classpath change.
Pass the published version of the runtime's artifact line as the recipe's fourth argument, with a new Maven repository:

```sh
mise x -- just examples-verify 2.3.1 4 "$(mktemp -d /tmp/protobuf-example-maven.XXXXXX)" 1.1.0
mise x java@temurin-17 just -- just examples-verify 1.20.6 3 "$(mktemp -d /tmp/protobuf-example-maven.XXXXXX)" 1.1.0-1.20
```

The recipe then builds and installs no library: the application resolves the published jar from Maven Central, the recipe compares the jar and its POM with Central's checksums, and runs the same tests and launch goals.
In your own application, depend on `1.1.0` for Flink 2.2 and 2.3 or `1.1.0-1.20` for Flink 1.20 LTS, and stay on that [artifact line]({{< relref "docs/compatibility#artifact-lines-and-version-order" >}}).
State from a development build carries no guarantee; consult the [compatibility guidance]({{< relref "docs/compatibility" >}}) first.
