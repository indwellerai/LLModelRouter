# Pinned to a patch release: a cached golang:1.27 image would keep building with an
# old toolchain (1.27.4 has GO-2026-7037/7038/7039/7049/7051/7052; 1.27.3 has
# GO-2026-6859 in net/http; 1.27.2 lacks 1.27.3's
# crypto/x509 security fix for outbound TLS; 1.27.1 has GO-2026-6617, an HTTP/2
# server crash in net/http).
FROM golang:1.27.5-alpine AS build
WORKDIR /src
COPY go.mod ./
COPY *.go ./
COPY internal ./internal
COPY web ./web
COPY LICENSE NOTICE THIRD_PARTY_NOTICES.md /notices/
COPY licenses/Unicode.txt licenses/MPL-2.0.txt licenses/CA-BUNDLE.txt /notices/licenses/
COPY tools/go-notices.sh /tmp/go-notices.sh
RUN sh /tmp/go-notices.sh /notices/licenses && \
    test "$(apk --no-network info -W /etc/ssl/certs/ca-certificates.crt | awk '{print $NF}')" = ca-certificates-bundle-20261020-r0 && \
    echo "$(grep -E '^[a-f0-9]{64}$' /notices/licenses/CA-BUNDLE.txt)  /etc/ssl/certs/ca-certificates.crt" | sha256sum -c -
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /llmodelrouter .

FROM scratch
LABEL org.opencontainers.image.title="LLModelRouter" org.opencontainers.image.vendor="Indweller AI" org.opencontainers.image.licenses="AGPL-3.0-only"
COPY --from=build /notices/ /usr/share/doc/llmodelrouter/
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=build /llmodelrouter /llmodelrouter
WORKDIR /app
# Never root, even without Compose's user: (the usual first host user, so a
# mounted ./data stays the host user's).
USER 1000:1000
EXPOSE 4000
ENTRYPOINT ["/llmodelrouter"]
CMD ["serve", "-config", "/app/config.json"]
