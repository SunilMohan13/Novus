# Extra CA certificates for image builds

Drop your organisation's TLS-inspection root CA here as a `.crt` file if your network
intercepts HTTPS. Any `*.crt` in this directory is installed into the images that need
outbound HTTPS at build time.

This directory is committed (with `.gitignore` excluding the certificates themselves)
so the `COPY` in the Dockerfiles always has something to copy. An empty directory is a
valid state: on a network without TLS inspection, nothing is installed and the build
behaves exactly as before.

## Why this is needed

The PDF processing image downloads Docling's layout and TableFormer weights from
Hugging Face at build time. If your network terminates and re-signs TLS, the container
sees a certificate issued by your proxy's CA rather than by a public one, and
verification fails:

```
httpx.ConnectError: [SSL: CERTIFICATE_VERIFY_FAILED] certificate verify failed:
unable to get local issuer certificate
```

The failure can look inconsistent because inspection is usually applied selectively.
On the Cisco Secure Access network this project was developed against, `pypi.org` is
not intercepted (so `pip install` succeeds) while `huggingface.co` is, which makes it
look as though the model download step is broken rather than the trust chain.

Confirm what you are dealing with:

```bash
docker run --rm python:3.12-slim sh -c \
  "echo | openssl s_client -connect huggingface.co:443 -servername huggingface.co 2>&1 \
   | grep -E 'issuer=|Verify return code'"
```

An `issuer=` naming your company, and `Verify return code: 20`, means you need the
certificate below. `Verify return code: 0 (ok)` means you do not.

## Exporting the certificate

**macOS** — export the root CA your proxy signs with. Find its name from the `issuer=`
line above (the chain ends at a root such as `Cisco Secure Access Root CA`), then:

```bash
security find-certificate -c "Cisco Secure Access Root CA" -p \
  /Library/Keychains/System.keychain > certs/corporate-ca.crt
```

If it is in your login keychain instead, use `~/Library/Keychains/login.keychain-db`.
To see what is available: `security find-certificate -a -Z /Library/Keychains/System.keychain | grep -i "alis"`.

**Linux** — the CA is usually already in `/usr/local/share/ca-certificates/` or
`/etc/pki/ca-trust/source/anchors/`; copy the relevant file here.

**Windows** — export the root CA from `certmgr.msc` in Base-64 encoded X.509 (.CER)
format and save it here with a `.crt` extension.

Verify what you exported before building:

```bash
openssl x509 -in certs/corporate-ca.crt -noout -subject -issuer -dates
```

A root CA has an identical subject and issuer. Check that `notAfter` is in the future —
an expired CA will fail the build with the same message it was meant to fix.

## What the build does with it

For each `*.crt` found here:

1. Copies it to `/usr/local/share/ca-certificates/` and runs `update-ca-certificates`,
   which covers `apt`, `curl` and anything using the OS trust store.
2. Appends it to `certifi`'s bundle, which is what `httpx` and `huggingface_hub`
   actually read. Step 1 alone does not help them, because they pass certifi's path
   explicitly rather than using the system default.

Certificate verification is never disabled. Turning it off would make the build succeed
while leaving the image trusting anything, and the model weights are executable
content — a bad download is not a cosmetic problem.

## Notes

- Certificates are gitignored. They are not secret (a root CA is a public key), but
  they identify your network, and different developers need different ones.
- Only trust a CA you obtained from your own machine's trust store or your security
  team. Do not download one from a search result.
- If your CA rotates, replace the file and rebuild with `--no-cache` on the affected
  stage; the installed bundle is baked into an image layer.
