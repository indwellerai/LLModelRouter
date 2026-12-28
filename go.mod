module llmodelrouter

// The oldest Go that may build it: 1.27.4 has GO-2026-7037, 7038, 7039, 7049,
// 7051 and 7052 (net/http, encoding/json, mime/multipart), 1.27.3 has GO-2026-6859 (net/http), 1.27.2
// lacks the crypto/x509 security fix of 1.27.3 (intermediate certificates of
// concern blocked), and 1.27.1 has GO-2026-6617 (an HTTP/2 server crash). An
// older local Go switches to 1.27.5 by itself (GOTOOLCHAIN=auto), and with
// GOTOOLCHAIN=local refuses to build instead.
go 1.27.5
