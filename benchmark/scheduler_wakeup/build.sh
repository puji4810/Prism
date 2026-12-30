#!/usr/bin/env bash
# Run from Prism root. Build isolated copies to keep the shipping hot path untouched.
set -euo pipefail
here=benchmark/scheduler_wakeup
out=build/wake-n-next
part=${1:-bench}
shift || :
if [ "$#" = 0 ]; then set -- hybrid pull notify event poll scout; fi
jobs=${JOBS:-7}
export CXX=${CXX:-g++}
for mode in "$@"; do
    case $mode in
        hybrid|pull|notify|poll|event|scout|watch) dir=$out/$mode ;;
        patrol-hybrid|patrol-watch|patrol-park|patrol-fair|patrol-deep|patrol-timed|patrol-b8|patrol-b128)
            mode=${mode#patrol-}
            dir=build/patrol/$mode ;;
        *) exit 2 ;;
    esac
    mkdir -p "$dir"/{include,util,obj}
    cp -R include/. "$dir/include/"
    for f in include/scheduler.h util/scheduler.cpp; do
        sed 's/\r$//' "$f" > "$dir/$f"
    done
    if [ "$mode" = hybrid ] && [ "$part" != snapshot ] && [ "$part" != trace ]; then
        # Keep the reference implementation intact. Only probes require access.
        if [ "$part" = bench ]; then
            sed -i '/^\s*class CpuThreadPool$/ {n; a\        friend struct Probe;
            }' "$dir/include/scheduler.h"
        fi
    else
        patch -s -p1 -F0 -d "$dir" < "$here/policies.patch"
        if [[ $dir == build/patrol/* ]]; then
            patch -s -p1 -F0 -d "$dir" < "$here/patrol/demand.patch"
        fi
    fi
    flags="-std=c++23 -O3 -DNDEBUG -pthread -I$dir/include -Isrc -Iutil -Ibuild/generated -Ibenchmark -I$here"
    case $mode in
        timed) flags+=" -DWAKE_POLICY=fair -DPATROL_TIMED" ;;
        b8|b128) flags+=" -DWAKE_POLICY=fair -DPATROL_BATCH=${mode#b}" ;;
        *) flags+=" -DWAKE_POLICY=$mode" ;;
    esac
    if [ "$mode" = scout ]; then flags+=" -DSTUDY_SCOUT"; fi
    sched=$dir/util/scheduler.cpp
    case $part in
        trace)
            $CXX $flags -DPATROL_TRACE -I"$here/patrol" "$sched" "$here/patrol/pressure.cpp" -o "$dir/trace"
            ;;
        bench)
            $CXX $flags "$sched" benchmark/scheduler_bench.cpp -o "$dir/bench"
            $CXX $flags -ffunction-sections -fdata-sections "$sched" src/async_runtime.cpp src/task_scope.cpp "$here/probe.cpp" -Wl,--gc-sections -o "$dir/probe"
            ;;
        snapshot)
            $CXX $flags -DSTUDY_SNAPSHOT "$sched" "$here/snapshot.cpp" -o "$dir/snapshot"
            ;;
        db|tests)
            sources=("$sched")
            if [ "$part" = db ]; then
                crc=${CRC32C:-$(ls -d ~/.xmake/packages/c/crc32c/1.1.2/* | tail -1)}
                flags+=" -I$crc/include"
                sources+=(src/*.cpp "$dir"/include/table/*.cpp benchmark/kv_bench_lib.cpp benchmark/continuation_bench.cpp)
                for file in util/*.cpp; do
                    if [ "$file" != util/scheduler.cpp ]; then sources+=("$file"); fi
                done
                libs=("$crc/lib/libcrc32c.a")
            else
                sources+=(tests/scheduler_*.cpp tests/structured_task_test.cpp src/io_reactor.cpp src/async_runtime.cpp src/task_scope.cpp src/runtime_metrics.cpp)
                flags+=" -ffunction-sections -fdata-sections"
                libs=(-Wl,--gc-sections -lgtest -lgtest_main)
            fi
            export flags dir
            printf '%s\n' "${sources[@]}" | xargs -n1 -P "$jobs" bash -ec '"$CXX" $flags -c "$0" -o "$dir/obj/${0##*/}.o"'
            objects=()
            for file in "${sources[@]}"; do objects+=("$dir/obj/${file##*/}.o"); done
            $CXX -pthread "${objects[@]}" "${libs[@]}" -o "$dir/$part"
            ;;
        *) exit 2 ;;
    esac
    echo "Built $mode/$part"
done
