#!/bin/sh
set -eu

REPO="${MOLTEN_REPO:-SpellingDragon/molten}"
VERSION="${MOLTEN_VERSION:-latest}"
INSTALL_DIR="${MOLTEN_INSTALL_DIR:-$HOME/.local/bin}"
STATE_DIR="${MOLTEN_STATE_DIR:-$HOME/.config/molten}"
API_BASE="${MOLTEN_API_BASE:-https://api.github.com}"
GITHUB_BASE="${MOLTEN_GITHUB_BASE:-https://github.com}"
RAW_BASE="${MOLTEN_RAW_BASE:-https://raw.githubusercontent.com}"

say() {
    printf '[molten-install] %s\n' "$*"
}

err() {
    printf '[molten-install] error: %s\n' "$*" >&2
    exit 1
}

need_cmd() {
    command -v "$1" >/dev/null 2>&1
}

fetch_to() {
    url="$1"
    dest="$2"
    if need_cmd curl; then
        curl -fsSL "$url" -o "$dest"
    elif need_cmd wget; then
        wget -qO "$dest" "$url"
    else
        err "curl or wget is required to download release artifacts"
    fi
}

compute_sha256() {
    file="$1"
    if need_cmd sha256sum; then
        sha256sum "$file" | awk '{print $1}'
    elif need_cmd shasum; then
        shasum -a 256 "$file" | awk '{print $1}'
    elif need_cmd openssl; then
        openssl dgst -sha256 "$file" | awk '{print $NF}'
    else
        err "sha256sum, shasum, or openssl is required for SHA-256 verification"
    fi
}

detect_target() {
    os="$(uname -s 2>/dev/null || printf 'unknown')"
    arch="$(uname -m 2>/dev/null || printf 'unknown')"

    case "$os" in
        Darwin) os_part="apple-darwin" ;;
        Linux) os_part="unknown-linux-gnu" ;;
        *)
            printf ''
            return 0
            ;;
    esac

    case "$arch" in
        x86_64 | amd64) arch_part="x86_64" ;;
        arm64 | aarch64) arch_part="aarch64" ;;
        *)
            printf ''
            return 0
            ;;
    esac

    printf '%s-%s' "$arch_part" "$os_part"
}

resolve_tag() {
    if [ "$VERSION" != "latest" ]; then
        case "$VERSION" in
            v*) printf '%s' "$VERSION" ;;
            *) printf 'v%s' "$VERSION" ;;
        esac
        return 0
    fi

    meta_file="$1"
    if ! fetch_to "${API_BASE}/repos/${REPO}/releases/latest" "$meta_file" 2>/dev/null; then
        printf ''
        return 0
    fi

    sed -n 's/.*"tag_name"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p' "$meta_file" | head -n 1
}

bootstrap_config() {
    src_cfg="$1"
    if [ -f "${STATE_DIR}/config.toml" ] || [ -f "${STATE_DIR}/config.json" ]; then
        return 0
    fi
    mkdir -p "$STATE_DIR"
    chmod 700 "$STATE_DIR" 2>/dev/null || true
    if [ -n "$src_cfg" ] && [ -f "$src_cfg" ]; then
        cp "$src_cfg" "${STATE_DIR}/config.toml"
        chmod 600 "${STATE_DIR}/config.toml" 2>/dev/null || true
        say "Initialized default config at ${STATE_DIR}/config.toml"
    elif fetch_to "${RAW_BASE}/${REPO}/main/config.example.toml" "${STATE_DIR}/config.toml" 2>/dev/null; then
        chmod 600 "${STATE_DIR}/config.toml" 2>/dev/null || true
        say "Initialized default config at ${STATE_DIR}/config.toml"
    fi
}

install_from_source() {
    tmp_root="$1"
    if ! need_cmd cargo; then
        err "no prebuilt archive available for this platform/version and cargo was not found; install Rust 1.85+ (https://rustup.rs) and re-run"
    fi
    say "Building molten from source via cargo (${GITHUB_BASE}/${REPO}.git)..."
    cargo_stage="${tmp_root}/cargo-root"
    cargo install --git "${GITHUB_BASE}/${REPO}.git" --locked --root "$cargo_stage" molten
    mkdir -p "$INSTALL_DIR"
    install -m 0755 "${cargo_stage}/bin/molten" "${INSTALL_DIR}/molten"
    bootstrap_config ""
}

main() {
    tmp_dir="$(mktemp -d 2>/dev/null || mktemp -d -t molten-install)"
    trap 'rm -rf "$tmp_dir"' EXIT INT TERM

    target="$(detect_target)"
    tag="$(resolve_tag "${tmp_dir}/release.json")"

    installed_prebuilt=0
    if [ -n "$target" ] && [ -n "$tag" ]; then
        stage="molten-${tag}-${target}"
        archive_url="${GITHUB_BASE}/${REPO}/releases/download/${tag}/${stage}.tar.gz"
        sum_url="${archive_url}.sha256"
        archive_path="${tmp_dir}/${stage}.tar.gz"
        sum_path="${tmp_dir}/${stage}.tar.gz.sha256"

        say "Downloading prebuilt ${stage}.tar.gz..."
        if fetch_to "$archive_url" "$archive_path" 2>/dev/null && fetch_to "$sum_url" "$sum_path" 2>/dev/null; then
            expected="$(awk '{print $1}' "$sum_path" | tr 'A-F' 'a-f')"
            actual="$(compute_sha256 "$archive_path" | tr 'A-F' 'a-f')"
            if [ -z "$expected" ] || [ "$expected" != "$actual" ]; then
                err "SHA-256 verification failed for ${stage}.tar.gz (expected ${expected:-<empty>}, got ${actual})"
            fi
            say "Verified SHA-256 (${actual})"
            tar -xzf "$archive_path" -C "$tmp_dir"
            bin_src="${tmp_dir}/${stage}/molten"
            [ -f "$bin_src" ] || err "extracted archive missing binary: ${stage}/molten"
            mkdir -p "$INSTALL_DIR"
            install -m 0755 "$bin_src" "${INSTALL_DIR}/molten"
            bootstrap_config "${tmp_dir}/${stage}/config.example.toml"
            installed_prebuilt=1
        else
            say "Prebuilt archive for ${target} (${tag}) not found; falling back to cargo build."
        fi
    fi

    if [ "$installed_prebuilt" -eq 0 ]; then
        install_from_source "$tmp_dir"
    fi

    say "Installed molten to ${INSTALL_DIR}/molten"
    case ":${PATH:-}:" in
        *":${INSTALL_DIR}:"*) ;;
        *)
            say "Add ${INSTALL_DIR} to your PATH:"
            printf '  export PATH="%s:$PATH"\n' "$INSTALL_DIR"
            ;;
    esac

    printf '\nNext steps:\n'
    printf '  molten connect qoder   # or: claude | dsh (add --mcp-only to keep your native model provider)\n'
    printf '  molten doctor\n'
    printf '  molten up              # or: molten serve\n'
}

main "$@"
