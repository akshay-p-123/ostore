# Linux build and test environment. The digest pins GCC 16.2.0 on Debian 13.
FROM gcc@sha256:e2338072078aed0635b9e06de17d9fe2692adbd6d86515523e9f7cb635dc2e34
# librocksdb-dev is for the metadata store and the benchmarks.
# libxxhash-dev is for the checksums in data files.
# libboost-dev is for the HTTP server. Only its headers are used.
# libexpat1-dev reads the XML that clients send.
# googletest installs its source in /usr/src/googletest, to be built with our compiler and flags.
RUN apt-get update \
 && apt-get install -y --no-install-recommends cmake ninja-build gdb googletest librocksdb-dev \
      libxxhash-dev libboost-dev libexpat1-dev \
 && rm -rf /var/lib/apt/lists/*
# The same RocksDB version as librocksdb-dev, built for the data race checker. The checker cannot
# see the locks inside Debian's build, and reports races that are not there.
# RocksDB passes -pie only to the linker. GCC needs it too, to pick matching startup files:
# without it, no program links on x86 and CMake reports that it cannot find Threads.
RUN curl -fsSL -o /tmp/rocksdb.tar.gz \
      https://github.com/facebook/rocksdb/archive/refs/tags/v9.10.0.tar.gz \
 && echo "fdccab16133c9d927a183c2648bcea8d956fb41eb1df2aacaa73eb0b95e43724  /tmp/rocksdb.tar.gz" \
      | sha256sum --check \
 && mkdir -p /tmp/rocksdb /opt/rocksdb-tsan \
 && tar xzf /tmp/rocksdb.tar.gz -C /tmp/rocksdb --strip-components=1 \
 && cmake -S /tmp/rocksdb -B /tmp/rocksdb/out -G Ninja -DCMAKE_BUILD_TYPE=Release \
      -DWITH_TSAN=ON -DCMAKE_EXE_LINKER_FLAGS=-pie \
      -DPORTABLE=1 -DUSE_RTTI=ON -DFAIL_ON_WARNINGS=OFF -DWITH_GFLAGS=OFF \
      -DWITH_TESTS=OFF -DWITH_BENCHMARK_TOOLS=OFF -DWITH_TOOLS=OFF -DWITH_CORE_TOOLS=OFF \
 && cmake --build /tmp/rocksdb/out --target rocksdb-shared \
 && cp -P /tmp/rocksdb/out/librocksdb.so* /opt/rocksdb-tsan/ \
 && rm -rf /tmp/rocksdb /tmp/rocksdb.tar.gz
WORKDIR /work
