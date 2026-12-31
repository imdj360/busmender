# Builds the `busmender` command line for Linux, with its libraries next to it. See build.sh.
# An old release, so that the result also runs on others: a program needs at least the glibc it was
# built with. Blood needs a newer clang than this release uses by default.
FROM debian:12 AS deps
RUN apt-get update -q && apt-get install -yq --no-install-recommends \
    curl ca-certificates git clang-19 lld-19 gcc g++ make cmake perl patchelf libc6-dev pkg-config python3 \
    && ln -s clang-19 /usr/bin/clang && ln -s clang++-19 /usr/bin/clang++ && ln -s ld.lld-19 /usr/bin/ld.lld
WORKDIR /work
RUN curl -fsSL -o openssl.tar.gz https://github.com/openssl/openssl/releases/download/openssl-3.5.10/openssl-3.5.10.tar.gz \
    && curl -fsSL -o proton.tar.gz https://archive.apache.org/dist/qpid/proton/0.41.1/qpid-proton-0.41.1.tar.gz \
    && echo "809c73022dfbda5dc7c6c6908cb838d59cbbace61c02f4e6b5cbf0b3c456ca03  openssl.tar.gz" | sha256sum -c - \
    && echo "03d9ba7f88c62524c125de8b1aff997313dcddb35e98c5a7927c0844842f9121  proton.tar.gz" | sha256sum -c - \
    && tar -xzf openssl.tar.gz && tar -xzf proton.tar.gz
RUN cd openssl-3.5.10 \
    && ./Configure no-shared no-tests no-apps no-docs no-module --prefix=/work/deps --openssldir=/etc/ssl --libdir=lib >/dev/null \
    && make -j"$(nproc)" >/dev/null 2>&1 && make install_sw >/dev/null
# With clang, as on the Mac: gcc stops at a warning about Proton's code.
RUN CC=clang CXX=clang++ cmake -S qpid-proton-0.41.1 -B build -DCMAKE_BUILD_TYPE=Release -DCMAKE_INSTALL_PREFIX=/usr/local -DLIB_INSTALL_DIR=lib \
        -DBUILD_BINDINGS= -DBUILD_TESTING=OFF -DBUILD_EXAMPLES=OFF -DBUILD_TOOLS=OFF -DENABLE_FUZZ_TESTING=OFF \
        -DENABLE_LINKTIME_OPTIMIZATION=OFF -DPROACTOR=none -DSASL_IMPL=none -DSSL_IMPL=openssl \
        -DOPENSSL_ROOT_DIR=/work/deps -DOPENSSL_USE_STATIC_LIBS=TRUE -DCMAKE_SHARED_LINKER_FLAGS=-Wl,--exclude-libs,ALL \
    && cmake --build build -j"$(nproc)" && cmake --install build && ldconfig
RUN curl -fsSL https://blood-lang.org/install.sh | sh -s -- --version 0.0.28
ENV PATH=/root/.blood/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin

FROM deps AS build
COPY . /src
WORKDIR /src
# By default, Blood builds for x86-64 processors with AVX2.
RUN mkdir -p /out/busmender/lib /out/busmender/licenses \
    && BLOOD_CPU=generic blood build sb_cli.main --release -o /out/busmender/busmender \
    && cp -L /usr/local/lib/libqpid-proton-core.so.10 /out/busmender/lib/ \
    && patchelf --set-rpath '$ORIGIN/lib' /out/busmender/busmender \
    && cp LICENSE /out/busmender/licenses/busmender.txt \
    && cp /work/qpid-proton-0.41.1/LICENSE.txt /out/busmender/licenses/qpid-proton.txt \
    && cp /work/qpid-proton-0.41.1/NOTICE.txt /out/busmender/licenses/qpid-proton-notice.txt \
    && cp /work/openssl-3.5.10/LICENSE.txt /out/busmender/licenses/openssl.txt \
    && tar -czf /out/busmender.tar.gz -C /out busmender

FROM scratch
COPY --from=build /out/busmender.tar.gz /
