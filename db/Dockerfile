FROM postgres:19-alpine@sha256:c11abae8b93955fd349fc6aa13cb13b950b8dd7a9317ed11d48f87446a2e641b AS base

FROM base AS builder
ADD --checksum=sha256:779b4fa74879819937e3212ada53b861ddb302327b96a831bb5d6d22ff4e2d30 https://codeload.github.com/reylosql/kyber/tar.gz/refs/tags/v0.1.1 /tmp/kyber.tar.gz
RUN apk add --no-cache build-base linux-headers \
    && tar -xzf /tmp/kyber.tar.gz -C /tmp \
    && make -C /tmp/kyber-0.1.1/extension -j2 with_llvm=no install DESTDIR=/out

FROM base
COPY --from=builder /out/ /
# The entrypoint only needs gosu when starting as root.
RUN rm /usr/local/bin/gosu \
    && echo 'CREATE EXTENSION kyber;' > /docker-entrypoint-initdb.d/kyber.sql
USER postgres
