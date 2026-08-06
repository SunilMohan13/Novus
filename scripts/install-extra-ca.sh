#!/bin/sh
#
# Install extra CA certificates into a container image, for networks that inspect TLS.
#
# Where a proxy terminates and re-signs TLS (Cisco Secure Access and equivalents), the
# container is handed a certificate issued by the proxy's CA instead of the origin's.
# Verification then fails against every intercepted host — api.openai.com and
# huggingface.co among them — while anything the proxy passes through untouched keeps
# working. That asymmetry is what makes this confusing to diagnose: pypi.org is commonly
# exempt, so pip succeeds and only the calls that matter fail.
#
# Supplying no certificate is a valid state, and is what an uninspected network needs, so
# an empty certs/ directory must leave the image untouched rather than fail the build.
#
# Two stores have to be updated, and they are not interchangeable:
#
#   system  - the OS trust store, used by apt, wget, git and OpenSSL's default paths.
#   certifi - Python's bundled trust store. httpx passes certifi's bundle to OpenSSL
#             explicitly rather than relying on the default verify paths, so an OS-level
#             CA is invisible to it and SSL_CERT_FILE has no effect. Since the OpenAI SDK
#             and huggingface_hub are both built on httpx, skipping this step leaves every
#             AI call failing even though the system store is correct.
#
# The certifi step must run after pip, because pip is what installs certifi. Hence two
# invocations rather than one.
#
# Usage, from a Dockerfile:
#     COPY certs/ /tmp/extra-ca/
#     COPY scripts/install-extra-ca.sh /usr/local/bin/install-extra-ca
#     RUN install-extra-ca system
#     ... pip install ...
#     RUN install-extra-ca certifi

set -e

STAGE_DIR="${EXTRA_CA_STAGE_DIR:-/tmp/extra-ca}"
TRUST_DIR=/usr/local/share/ca-certificates/novus

# Certificates are staged in a directory rather than copied straight into the trust store
# because COPY cannot filter: certs/ also carries documentation, and a directory that is
# allowed to be empty of certificates cannot be the source of a COPY that must not fail.
install_system() {
    installed=0
    for cert in $(find "$STAGE_DIR" -maxdepth 1 -type f \( -name '*.crt' -o -name '*.pem' \) 2>/dev/null | sort); do
        openssl x509 -in "$cert" -noout -subject \
            || { echo "ERROR: $cert is not a readable PEM certificate" >&2; exit 1; }
        mkdir -p "$TRUST_DIR"
        cp "$cert" "$TRUST_DIR/$(basename "${cert%.*}").crt"
        installed=1
    done

    if [ "$installed" = 1 ]; then
        update-ca-certificates
        echo "Installed extra CA certificates into the system trust store"
    else
        echo "No extra CA certificates supplied; using the default trust store"
    fi

    rm -rf "$STAGE_DIR"
}

install_certifi() {
    extra="$(find "$TRUST_DIR" -maxdepth 1 -type f -name '*.crt' 2>/dev/null | sort)"
    if [ -z "$extra" ]; then
        echo "No extra CA certificates present; leaving certifi's bundle alone"
        return 0
    fi

    bundle="$(python -c 'import certifi; print(certifi.where())')"
    for cert in $extra; do
        cat "$cert" >> "$bundle"
    done

    # Fail the build here rather than at runtime if the bundle was corrupted by appending.
    python -c "import certifi, ssl; ssl.create_default_context(cafile=certifi.where())"
    echo "Appended extra CA certificates to $bundle"
}

case "$1" in
    system)  install_system ;;
    certifi) install_certifi ;;
    *)
        echo "Usage: $0 {system|certifi}" >&2
        exit 2
        ;;
esac
