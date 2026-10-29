# Identity dev signing key

`dev-signing-key.pem` is a **dev-only** RSA key (PKCS#8 PEM) that signs Identity's tokens in the local
stack and in tests (ADR-0121). It is public in this repository, so never use it in a deployed
environment: mount a different key and set `STREAMING_IDENTITY_SIGNING_KEY_LOCATION` and
`STREAMING_IDENTITY_SIGNING_KEY_ID`.

Regenerate with:

    openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:2048 -out dev-signing-key.pem
