#!/bin/bash
set -eo pipefail

STEP=$1
LABELS=$2

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

BSBM_SUITE=("bsbm_explore" "bsbm_business_intelligence")
SCALAR_UDFS_SUITE=("scalar" "scalar_binary")

all_benchmarks() {
    cargo bench --no-run --message-format=json 2>/dev/null \
        | jq -r 'select(.reason == "compiler-artifact" and (.target.kind | index("bench"))) | .target.name' \
        | sort -u
}

# Checks whether a crate of the workspace has a bench target named $1.
bench_exists() {
    cargo metadata --no-deps --format-version 1 \
        | jq -e --arg name "$1" \
            'any(.packages[].targets[]; (.kind | index("bench")) and .name == $name)' > /dev/null
}

# Checks whether the bench target named $1 uses gungraun rather than Criterion.
is_gungraun_bench() {
    local bench_src
    bench_src=$(cargo metadata --no-deps --format-version 1 \
        | jq -r --arg name "$1" \
            '.packages[].targets[] | select((.kind | index("bench")) and .name == $name) | .src_path' \
        | head -n 1)
    [[ -n "$bench_src" ]] && grep -q 'gungraun' "$bench_src"
}

# Checks whether a saved gungraun baseline named $1 exists in target/gungraun.
gungraun_baseline_exists() {
    [[ -d target/gungraun ]] && find target/gungraun -name "*.base@$1" -print -quit | grep -q .
}

# Ensures valgrind and the locked gungraun-runner version are available.
# Output is sent to stderr so it never pollutes comparison output captured from stdout.
ensure_gungraun_runner() {
    if ! command -v valgrind >/dev/null 2>&1 && command -v apt-get >/dev/null 2>&1; then
        apt-get update >&2 && apt-get install -y valgrind >&2
    fi

    local expected
    expected=$(cargo metadata --format-version 1 --locked \
        | jq -r '.packages[] | select(.name == "gungraun") | .version' \
        | head -n 1)
    if [[ -z "$expected" ]]; then
        return 0
    fi
    if command -v gungraun-runner >/dev/null 2>&1 \
        && [[ "$(gungraun-runner --version)" == "gungraun-runner $expected" ]]; then
        return 0
    fi
    cargo binstall --no-confirm "gungraun-runner@${expected}" >&2
}

# Gungraun disables ASLR via `setarch <arch> -R` by default, which can fail in restricted
# containers where `personality(ADDR_NO_RANDOMIZE)` is blocked by seccomp.
GUNGRAUN_EXTRA_ARGS=()
if command -v setarch >/dev/null 2>&1 && ! setarch "$(uname -m)" -R true 2>/dev/null; then
    GUNGRAUN_EXTRA_ARGS+=(--allow-aslr=true)
fi

BENCHES_TO_RUN=()
# LABELS is comma separated, e.g., "bsbm,scalar-udfs"
IFS=',' read -ra LABEL_ARRAY <<< "$LABELS"
for label in "${LABEL_ARRAY[@]}"; do
    case "$label" in
        all)
            BENCHES_TO_RUN+=($(all_benchmarks))
            ;;
        bsbm)
            BENCHES_TO_RUN+=("${BSBM_SUITE[@]}")
            ;;
        scalar-udfs)
            BENCHES_TO_RUN+=("${SCALAR_UDFS_SUITE[@]}")
            ;;
        bsbm-explore)
            BENCHES_TO_RUN+=("bsbm_explore")
            ;;
        bsbm-bi)
            BENCHES_TO_RUN+=("bsbm_business_intelligence")
            ;;
        engine-overhead)
            BENCHES_TO_RUN+=("engine_overhead")
            ;;
        *)
            BENCHES_TO_RUN+=("$label")
            ;;
    esac
done

if [[ ${#BENCHES_TO_RUN[@]} -eq 0 ]]; then
    echo "No benchmarks to run."
    exit 0
fi

# Unique benches
# Using associative array or simply sort -u
UNIQUE_BENCHES=($(echo "${BENCHES_TO_RUN[@]}" | tr ' ' '\n' | sort -u | tr '\n' ' '))

# TODO: Remove once crit benchmarks are independent of env variables
export RDF_FUSION_STORAGE_DELTA_ASSUME_SINGLE_NODE=true
export RDF_FUSION_BENCH_NUM_PRODUCTS="${RDF_FUSION_BENCH_NUM_PRODUCTS:-10000}"

for bench in "${UNIQUE_BENCHES[@]}"; do
    # Gungraun baseline names only allow ASCII alphanumeric characters and '_'.
    baseline_suffix="${bench//-/_}"
    if [[ "$STEP" == "main" ]]; then
        # Benchmarks that are introduced by the candidate branch do not exist on main.
        if ! bench_exists "$bench"; then
            echo "Skipping $bench: it does not exist on main."
            continue
        fi
        if is_gungraun_bench "$bench"; then
            ensure_gungraun_runner
            cargo bench --bench "$bench" -- --parallel=auto "${GUNGRAUN_EXTRA_ARGS[@]}" --save-baseline="main_${baseline_suffix}"
        else
            cargo bench --bench "$bench" -- --save-baseline "main-$bench"
        fi
    elif [[ "$STEP" == "candidate" ]]; then
        if is_gungraun_bench "$bench"; then
            ensure_gungraun_runner
            cargo bench --bench "$bench" -- --parallel=auto "${GUNGRAUN_EXTRA_ARGS[@]}" --save-baseline="candidate_${baseline_suffix}"
        else
            cargo bench --bench "$bench" -- --save-baseline "candidate-$bench"
        fi
    elif [[ "$STEP" == "compare" ]]; then
        if is_gungraun_bench "$bench"; then
            ensure_gungraun_runner
            if gungraun_baseline_exists "main_${baseline_suffix}"; then
                GUNGRAUN_COLOR=never cargo bench --bench "$bench" -- \
                    --baseline="main_${baseline_suffix}" \
                    --load-baseline="candidate_${baseline_suffix}" \
                    --output-format=json \
                    | python3 "${SCRIPT_DIR}/format-gungraun.py"
            else
                echo "No gungraun baseline for $bench on main. Showing the candidate only."
                GUNGRAUN_COLOR=never cargo bench --bench "$bench" -- \
                    --baseline="candidate_${baseline_suffix}" \
                    --load-baseline="candidate_${baseline_suffix}" \
                    --output-format=json \
                    | python3 "${SCRIPT_DIR}/format-gungraun.py" --candidate-only
            fi
        elif critcmp --baselines | grep -qx "main-$bench"; then
            critcmp "main-$bench" "candidate-$bench"
        else
            echo "No baseline for $bench on main. Showing the candidate only."
            critcmp "candidate-$bench"
        fi
    else
        echo "Unknown step: $STEP"
        exit 1
    fi
done
