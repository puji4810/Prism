local common_files = {"$(projectdir)/src/*.cpp", "$(projectdir)/util/*.cpp", "$(projectdir)/include/table/*.cpp"}
local common_includedirs = {"$(builddir)/generated", "$(projectdir)/include", "$(projectdir)/src", "$(projectdir)/util"}

add_packages("crc32c")

target("scheduler_bench")
    set_kind("binary")
    add_files("$(projectdir)/benchmark/scheduler_bench.cpp")
    add_files("$(projectdir)/util/scheduler.cpp", "$(projectdir)/src/runtime_metrics.cpp")
    add_includedirs(common_includedirs)

target("kv_bench")
    set_kind("binary")
    add_files(common_files)
    add_files("$(projectdir)/benchmark/kv_bench.cpp")
    add_files("$(projectdir)/benchmark/kv_bench_lib.cpp")
    add_includedirs(common_includedirs)
    add_includedirs("$(projectdir)/benchmark")
    add_packages("crc32c")
    if has_config("runtime_metrics") then
        add_defines("PRISM_RUNTIME_METRICS")
    end

target("async_bench")
    set_kind("binary")
    add_files(common_files)
    add_files("$(projectdir)/benchmark/async_bench.cpp")
    add_files("$(projectdir)/benchmark/kv_bench_lib.cpp")
    add_includedirs(common_includedirs)
    add_includedirs("$(projectdir)/benchmark")
    add_packages("crc32c")

target("func_overhead_bench")
    set_kind("binary")
    add_files(common_files)
    add_files("$(projectdir)/benchmark/function_overhead_bench.cpp")
    add_includedirs(common_includedirs)
    add_includedirs("$(projectdir)/benchmark")
    add_packages("crc32c")
    if has_config("runtime_metrics") then
        add_defines("PRISM_RUNTIME_METRICS")
    end

target("continuation_bench")
    set_kind("binary")
    add_files(common_files)
    add_files("$(projectdir)/benchmark/continuation_bench.cpp", "$(projectdir)/benchmark/kv_bench_lib.cpp")
    add_includedirs(common_includedirs)
    add_includedirs("$(projectdir)/benchmark")
    add_packages("crc32c")

target("wal_rotation_bench")
    set_kind("binary")
    add_files(common_files)
    add_files("$(projectdir)/benchmark/wal_rotation_bench.cpp", "$(projectdir)/benchmark/kv_bench_lib.cpp")
    add_includedirs(common_includedirs)
    add_includedirs("$(projectdir)/benchmark")
    add_packages("crc32c")
