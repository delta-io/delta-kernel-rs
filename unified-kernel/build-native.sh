#!/usr/bin/env bash
set -euo pipefail

module_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_dir="$(cd "$module_dir/.." && pwd)"

revision="${RUST_KERNEL_REV:-$(<"$module_dir/rust-kernel-revision")}"
if ! kernel_sha="$(git -C "$repo_dir" rev-parse --verify --quiet --end-of-options \
    "${revision}^{commit}")"; then
  echo "Cannot resolve Rust revision '$revision' to a local commit. Fetch it first." >&2
  exit 1
fi

case "$(uname -s)-$(uname -m)" in
  Linux-x86_64) platform=linux-x86_64 ;;
  Linux-aarch64|Linux-arm64) platform=linux-aarch64 ;;
  *) echo "Native packaging supports Linux x86_64 and aarch64 only." >&2; exit 1 ;;
esac

profile="${KERNEL_PROFILE:-release}"
case "$profile" in
  debug) profile_args=() ;;
  release) profile_args=(--release) ;;
  *) echo "KERNEL_PROFILE must be debug or release." >&2; exit 1 ;;
esac

# Native builds share one set of Maven inputs, even when they select different Rust commits.
mkdir -p "$module_dir/target"
exec 9>"$module_dir/target/native-build.lock"
flock 9
staging="$(mktemp -d "$module_dir/target/native-stage.XXXXXX")"
trap 'rm -rf -- "$staging"' EXIT

cargo_root="${CARGO_TARGET_DIR:-$module_dir/target/cargo}"
if [[ "$cargo_root" != /* ]]; then cargo_root="$module_dir/$cargo_root"; fi
source_dir="$module_dir/target/rust-source"
mkdir "$staging/source"
git -C "$repo_dir" archive "$kernel_sha" | tar -x -C "$staging/source"
# A stable source path lets Cargo reuse local crates across builds of the same revision.
rm -rf -- "$source_dir"
mv "$staging/source" "$source_dir"

features="default-engine-rustls,declarative-plans,delta-kernel-unity-catalog"
features+=",alloc-tracking,geo-type-in-dev,tracing,vendored-protoc"
features+=",adaptive-metadata-in-dev,internal-api"
export CARGO_TARGET_DIR="$cargo_root/commits/$kernel_sha/$platform"
mkdir -p "$CARGO_TARGET_DIR"
export DELTA_KERNEL_GIT_SHA="$kernel_sha"
if [[ "$profile" == release && -z "${CARGO_PROFILE_RELEASE_DEBUG:-}" ]]; then
  export CARGO_PROFILE_RELEASE_DEBUG=line-tables-only
fi

rust_lib_dir="$CARGO_TARGET_DIR/$profile"
echo "Building Rust Kernel $kernel_sha ($profile, $platform) with features: $features"
(cd "$source_dir" && cargo build --locked -p delta_kernel_ffi --features "$features" \
  "${profile_args[@]}")

header="$CARGO_TARGET_DIR/delta_kernel_ffi.h"
rust_lib="$rust_lib_dir/libdelta_kernel_ffi.so"
for artifact in "$rust_lib" "$header"; do
  [[ -f "$artifact" ]] || { echo "Missing Rust build output: $artifact" >&2; exit 1; }
done

native_dir="$staging/native-ffi"
resources="$staging/native-resources/native"
mkdir -p "$native_dir" "$resources/$platform" "$resources/include"
cp "$rust_lib" "$native_dir/"

cc="${CC:-cc}"
"$cc" -shared -fPIC -O2 -Wall -Wextra -Werror -DDEFINE_DEFAULT_ENGINE_BASE \
  -I"$(dirname "$header")" "$module_dir/native-ffi/kernel_helpers.c" \
  "$module_dir/native-ffi/kernel_abi_checks.c" -L"$native_dir" \
  -Wl,--no-as-needed -ldelta_kernel_ffi -Wl,-rpath,'$ORIGIN' \
  -o "$native_dir/libkernel_helpers.so"
"$cc" -Wall -Wextra -Werror -DDEFINE_DEFAULT_ENGINE_BASE -I"$(dirname "$header")" \
  "$module_dir/native-ffi/kernel_abi_checks_test.c" -L"$native_dir" \
  -Wl,--no-as-needed -lkernel_helpers -Wl,-rpath,'$ORIGIN' -o "$native_dir/abi-checks"
"$native_dir/abi-checks"

cp "$native_dir/libdelta_kernel_ffi.so" "$resources/$platform/"
cp "$native_dir/libkernel_helpers.so" "$resources/$platform/"
cp "$header" "$resources/include/"
printf '%s\n' "$kernel_sha" > "$resources/rust-kernel-revision"
cp -R "$source_dir/kernel/proto" "$staging/kernel-proto"

# Clear compiled Java outputs so removed protobuf types or native resources cannot survive
# a rebuild against a different ABI. Keep Cargo artifacts and downloaded protoc tools cached.
rm -rf -- "$module_dir/target/native-ffi" "$module_dir/target/native-resources" \
  "$module_dir/target/kernel-proto" "$module_dir/target/classes" "$module_dir/target/test-classes" \
  "$module_dir/target/generated-sources/protobuf" "$module_dir/target/maven-status"
mv "$staging/native-ffi" "$module_dir/target/native-ffi"
mv "$staging/native-resources" "$module_dir/target/native-resources"
mv "$staging/kernel-proto" "$module_dir/target/kernel-proto"
echo "Native libraries, ABI checks, and protos staged for $kernel_sha on $platform."
