# Linux build and test environment. The digest pins GCC 16.2.0 on Debian 13.
FROM gcc@sha256:e2338072078aed0635b9e06de17d9fe2692adbd6d86515523e9f7cb635dc2e34
# librocksdb-dev is for the metadata store and the benchmarks.
# libxxhash-dev is for the checksums in data files.
# googletest installs its source in /usr/src/googletest, to be built with our compiler and flags.
RUN apt-get update \
 && apt-get install -y --no-install-recommends cmake ninja-build gdb googletest librocksdb-dev \
      libxxhash-dev \
 && rm -rf /var/lib/apt/lists/*
WORKDIR /work
