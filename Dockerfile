# Reproducible environment for the six-language data pipeline benchmark (GH Archive v1).
# Prepared 2026-12-18 (v1 upgrade #2). Not built yet: docker is not installed on the measurement box.
# Toolchains are installed under /workspace/toolchains because the launchers and impl.toml build commands
# reference that path (impl/julia/jldata, impl/dotnet/dotdata, impl/java/bin/javadata, impl/*/impl.toml).
# Pinned to the versions of the MAIN 2026-12-18 measurement host (linux x86_64):
#   Go 1.27.3, Rust 1.100.1, Temurin OpenJDK 25.0.5.1+2, Maven 3.9.16, .NET SDK 11.0.101, Julia 1.13.5, Python 3.13 (Debian trixie).
FROM debian:trixie-slim

ENV DEBIAN_FRONTEND=noninteractive \
    DOTNET_CLI_TELEMETRY_OPTOUT=1 \
    DOTNET_NOLOGO=1

RUN apt-get update && apt-get install -y --no-install-recommends \
      bash ca-certificates curl git gzip xz-utils procps util-linux taskset \
      build-essential pkg-config libssl-dev zlib1g-dev libicu76 \
      python3 python3-venv \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /workspace/toolchains

# Go 1.27.3
RUN curl -sSfL https://go.dev/dl/go1.27.3.linux-amd64.tar.gz | tar -C /usr/local -xzf - \
    && ln -s /usr/local/go/bin/go /usr/local/bin/go && ln -s /usr/local/go/bin/gofmt /usr/local/bin/gofmt

# Rust 1.100.1 (standalone dist; impl/rust needs edition 2024 / rust-version 1.100)
RUN curl -sSfL https://static.rust-lang.org/dist/rust-1.100.1-x86_64-unknown-linux-gnu.tar.xz -o /tmp/rust.tar.xz \
    && mkdir -p /tmp/rust && tar -C /tmp/rust --strip-components=1 -xJf /tmp/rust.tar.xz \
    && /tmp/rust/install.sh --prefix=/usr/local --components=rustc,cargo,rust-std-x86_64-unknown-linux-gnu \
    && rm -rf /tmp/rust /tmp/rust.tar.xz

# Temurin OpenJDK 25.0.5.1+2 and Apache Maven 3.9.16
RUN mkdir -p /workspace/toolchains/jdk /workspace/toolchains/maven \
    && curl -sSfL "https://github.com/adoptium/temurin25-binaries/releases/download/jdk-25.0.5.1%2B2/OpenJDK25U-jdk_x64_linux_hotspot_25.0.5.1_2.tar.gz" \
       | tar -C /workspace/toolchains/jdk --strip-components=1 -xzf - \
    && curl -sSfL https://archive.apache.org/dist/maven/maven-3/3.9.16/binaries/apache-maven-3.9.16-bin.tar.gz \
       | tar -C /workspace/toolchains/maven --strip-components=1 -xzf -

# .NET SDK 11.0.101
RUN curl -sSfL https://dot.net/v1/dotnet-install.sh -o /tmp/dotnet-install.sh \
    && bash /tmp/dotnet-install.sh --version 11.0.101 --install-dir /workspace/toolchains/dotnet \
    && rm -f /tmp/dotnet-install.sh

# Julia 1.13.5
RUN mkdir -p /workspace/toolchains/julia /workspace/toolchains/julia-depot \
    && curl -sSfL https://julialang-s3.julialang.org/bin/linux/x64/1.13/julia-1.13.5-linux-x86_64.tar.gz \
       | tar -C /workspace/toolchains/julia --strip-components=1 -xzf -

RUN printf '%s\n' \
      'export JAVA_HOME=/workspace/toolchains/jdk' \
      'export PATH=/workspace/toolchains/jdk/bin:/workspace/toolchains/maven/bin:/workspace/toolchains/julia/bin:/workspace/toolchains/dotnet:$PATH' \
      'export DOTNET_CLI_TELEMETRY_OPTOUT=1 DOTNET_ROOT=/workspace/toolchains/dotnet' \
      'export JULIA_DEPOT_PATH=/workspace/toolchains/julia-depot' \
      > /workspace/toolchains/env.sh
ENV PATH=/usr/local/go/bin:/workspace/toolchains/jdk/bin:/workspace/toolchains/maven/bin:/workspace/toolchains/julia/bin:/workspace/toolchains/dotnet:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin \
    JAVA_HOME=/workspace/toolchains/jdk \
    DOTNET_ROOT=/workspace/toolchains/dotnet \
    JULIA_DEPOT_PATH=/workspace/toolchains/julia-depot

WORKDIR /workspace/go-data-lab
COPY . .

# Hash-pinned Python venvs (tools = verifier/oracles, impl/python = production row + python-native) and all builds.
# Same build steps as tools/bootstrap.sh, but without its rustup call (Rust is installed above from the pinned dist tarball).
RUN python3 -m venv tools/.venv && tools/.venv/bin/pip install -q --require-hashes -r tools/requirements.lock \
    && python3 -m venv impl/python/.venv && impl/python/.venv/bin/pip install -q --require-hashes -r impl/python/requirements.lock \
    && (cd impl/go && CGO_ENABLED=0 go build -mod=readonly -trimpath -ldflags='-s -w' -o bin/godata . \
        && cd iceberg && CGO_ENABLED=0 go build -mod=readonly -trimpath -ldflags='-s -w' -o ../bin/godata-iceberg .) \
    && (cd impl/rust && cargo build --release --locked --workspace -q) \
    && (source /workspace/toolchains/env.sh && cd impl/java && mvn -q -B compile) \
    && (source /workspace/toolchains/env.sh && cd impl/dotnet && dotnet build -c Release -o artifacts -v q) \
    && JULIA_DEPOT_PATH=/workspace/toolchains/julia-depot /workspace/toolchains/julia/bin/julia --project=impl/julia --startup-file=no -e 'using Pkg; Pkg.instantiate(); Pkg.precompile()'

# Default: 2-hour smoke correctness + A/A sanity check (needs data/, which is gitignored; mount it with -v).
CMD ["python3", "harness/run.py", "--plan", "plans/smoke.toml", "--out", "/tmp/smoke-out"]
