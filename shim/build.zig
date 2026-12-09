const std = @import("std");

const TargetConfig = struct {
    query: std.Target.Query,
    dir_name: []const u8,
    lib_name: []const u8,
};

pub fn build(b: *std.Build) void {
    const all_targets = b.option(bool, "all-targets", "Build for all supported platforms") orelse true;
    const optimize = b.standardOptimizeOption(.{});
    const native_target = b.standardTargetOptions(.{});

    const all_target_configs = [_]TargetConfig{
        .{
            .query = .{ .cpu_arch = .x86_64, .os_tag = .linux },
            .dir_name = "linux-x86-64",
            .lib_name = "libh2oclj.so",
        },
        .{
            .query = .{ .cpu_arch = .aarch64, .os_tag = .linux },
            .dir_name = "linux-aarch64",
            .lib_name = "libh2oclj.so",
        },
        .{
            .query = .{ .cpu_arch = .x86_64, .os_tag = .macos },
            .dir_name = "macos-x86-64",
            .lib_name = "libh2oclj.dylib",
        },
        .{
            .query = .{ .cpu_arch = .aarch64, .os_tag = .macos },
            .dir_name = "macos-aarch64",
            .lib_name = "libh2oclj.dylib",
        },
    };

    if (all_targets) {
        const native = native_target.result;
        const native_arch = native.cpu.arch;
        const native_os = native.os.tag;

        for (all_target_configs) |target_config| {
            const is_native = (target_config.query.cpu_arch == native_arch and target_config.query.os_tag == native_os);

            if (is_native) {
                const native_config = TargetConfig{
                    .query = .{ .cpu_model = .baseline },
                    .dir_name = target_config.dir_name,
                    .lib_name = target_config.lib_name,
                };
                buildShimForTarget(b, native_config, optimize);
            } else {
                buildShimForTarget(b, target_config, optimize);
            }
        }
    } else {
        const native = native_target.result;
        const native_arch = native.cpu.arch;
        const native_os = native.os.tag;

        var matched_config: ?TargetConfig = null;
        for (all_target_configs) |target_config| {
            if (target_config.query.cpu_arch == native_arch and target_config.query.os_tag == native_os) {
                matched_config = TargetConfig{
                    .query = .{ .cpu_model = .baseline },
                    .dir_name = target_config.dir_name,
                    .lib_name = target_config.lib_name,
                };
                break;
            }
        }

        const native_config = matched_config orelse {
            @panic("Unsupported native platform - add it to all_target_configs");
        };

        buildShimForTarget(b, native_config, optimize);
    }

    const test_h2o = b.dependency("h2o-zig", .{
        .target = b.graph.host,
        .optimize = optimize,
    }).artifact("h2o-evloop");
    const test_step = b.step("test", "Test native callbacks and fixed-slot lifetime");
    const native_tests = [_][]const u8{ "quic_forwarding", "address_tokens", "fixed_retention", "route_path", "socket_write_completion", "tls_cleanup", "tls_key_exchange", "proxy_lifecycle", "client" };
    for (native_tests) |test_name| {
        const run_test = addNativeTest(b, test_h2o, optimize, test_name, false);
        test_step.dependOn(&run_test.step);
        b.getInstallStep().dependOn(&run_test.step);
    }

    const tsan_step = b.step("test-tsan", "Run the native tests that use several threads under ThreadSanitizer (Linux x86-64)");
    const host = b.graph.host.result;
    if (host.os.tag == .linux and host.cpu.arch == .x86_64) {
        // The proxy and client tests check races inside H2O's socket pools,
        // so they link an H2O built with ThreadSanitizer. The other tests
        // check the shim.
        // The explicit option makes Zig build this H2O apart from test_h2o.
        const tsan_h2o = b.dependency("h2o-zig", .{
            .target = b.graph.host,
            .optimize = optimize,
            .@"use-aegis" = false,
        }).artifact("h2o-evloop");
        tsan_h2o.root_module.sanitize_thread = true;
        const threaded_tests = [_][]const u8{ "quic_forwarding", "address_tokens", "route_path", "proxy_lifecycle", "client" };
        for (threaded_tests) |test_name| {
            const pools = std.mem.eql(u8, test_name, "proxy_lifecycle") or std.mem.eql(u8, test_name, "client");
            const h2o = if (pools) tsan_h2o else test_h2o;
            const run_test = addNativeTest(b, h2o, optimize, test_name, true);
            if (h2o == tsan_h2o) {
                const suppressions = b.fmt("../src/shim/test_{s}.tsan.supp", .{test_name});
                run_test.addFileInput(b.path(suppressions));
                run_test.setEnvironmentVariable("TSAN_OPTIONS", b.fmt("halt_on_error=1 suppressions={s}", .{suppressions}));
            } else {
                run_test.setEnvironmentVariable("TSAN_OPTIONS", "halt_on_error=1");
            }
            // TSan replaces malloc, so the heap statistics do not follow allocations.
            run_test.setEnvironmentVariable("CLJ_SKIP_HEAP_TESTS", "1");
            tsan_step.dependOn(&run_test.step);
        }
    } else {
        tsan_step.dependOn(&b.addFail("test-tsan runs only on Linux x86-64").step);
    }

    const compile_flags_step = b.step("compile-flags", "Generate compile_flags.txt for LSP");
    const compile_flags_cmd = b.addSystemCommand(&[_][]const u8{ "sh", "-c" });

    const is_debug = optimize == .debug;
    const native_os = native_target.result.os.tag;
    const is_linux = native_os == .linux;
    const is_macos = native_os == .macos;

    const debug_flag = if (is_debug) "-DCLJ_DEBUG=1" else "-DCLJ_DEBUG=0";
    const os_flag = if (is_linux) "-D_GNU_SOURCE" else if (is_macos) "-D_DARWIN_C_SOURCE" else "";

    const cwd = b.root.root_dir.handle.realPathFileAlloc(b.graph.io, ".", b.allocator) catch @panic("cannot resolve shim directory");
    const compile_flags_script = std.fmt.allocPrint(b.allocator,
        \\echo '# Auto-generated by Zig build - do not edit' > ../src/shim/compile_flags.txt && \
        \\echo '-std=c17' >> ../src/shim/compile_flags.txt && \
        \\echo '-Wall' >> ../src/shim/compile_flags.txt && \
        \\echo '-Wextra' >> ../src/shim/compile_flags.txt && \
        \\echo '-Wno-null-pointer-subtraction' >> ../src/shim/compile_flags.txt && \
        \\echo '-Wno-missing-field-initializers' >> ../src/shim/compile_flags.txt && \
        \\echo '-D_POSIX_C_SOURCE=200809L' >> ../src/shim/compile_flags.txt && \
        \\echo '-DH2O_USE_LIBUV=0' >> ../src/shim/compile_flags.txt && \
        \\echo '{s}' >> ../src/shim/compile_flags.txt && \
        \\echo '{s}' >> ../src/shim/compile_flags.txt && \
        \\echo '-I{s}/../src/shim' >> ../src/shim/compile_flags.txt && \
        \\echo '-I{s}/../h2o-zig/zig-out/include' >> ../src/shim/compile_flags.txt
    , .{ debug_flag, os_flag, cwd, cwd }) catch unreachable;

    compile_flags_cmd.addArg(compile_flags_script);
    compile_flags_step.dependOn(&compile_flags_cmd.step);
}

fn addNativeTest(b: *std.Build, h2o: *std.Build.Step.Compile, optimize: std.builtin.OptimizeMode, test_name: []const u8, sanitize_thread: bool) *std.Build.Step.Run {
    const exe = b.addExecutable(.{
        .name = b.fmt("test-{s}{s}", .{ test_name, if (sanitize_thread) "-tsan" else "" }),
        .root_module = b.createModule(.{
            .target = b.graph.host,
            .optimize = optimize,
            .link_libc = true,
            .sanitize_thread = sanitize_thread,
        }),
    });
    exe.root_module.addCSourceFile(.{
        .file = b.path(b.fmt("../src/shim/test_{s}.c", .{test_name})),
        .flags = &.{ "-std=c17", "-D_GNU_SOURCE", "-DH2O_USE_LIBUV=0", "-DCLJ_DEBUG=0" },
    });
    exe.root_module.addIncludePath(h2o.getEmittedIncludeTree());
    exe.root_module.linkLibrary(h2o);
    exe.root_module.linkSystemLibrary("pthread", .{});
    exe.root_module.linkSystemLibrary("dl", .{});
    exe.root_module.linkSystemLibrary("m", .{});
    const run = b.addRunArtifact(exe);
    if (std.mem.eql(u8, test_name, "address_tokens") or std.mem.eql(u8, test_name, "tls_cleanup") or std.mem.eql(u8, test_name, "tls_key_exchange")) {
        run.addFileArg(b.path("../src/test/fixtures/server.crt"));
        run.addFileArg(b.path("../src/test/fixtures/server.key"));
    }
    if (std.mem.eql(u8, test_name, "proxy_lifecycle")) {
        run.addFileArg(b.path("../src/test/fixtures/server.crt"));
    }
    return run;
}

fn buildShimForTarget(b: *std.Build, target_config: TargetConfig, optimize: std.builtin.OptimizeMode) void {
    const target = b.resolveTargetQuery(target_config.query);
    const is_debug = optimize == .debug;
    const is_linux = target.result.os.tag == .linux;
    const is_macos = target.result.os.tag == .macos;

    const h2o_dep = b.dependency("h2o-zig", .{
        .target = target,
        .optimize = optimize,
    });

    const artifact_name = std.fmt.allocPrint(
        b.allocator,
        "h2oclj-{s}",
        .{target_config.dir_name},
    ) catch unreachable;

    const shim = b.addLibrary(.{
        .name = artifact_name,
        .root_module = b.createModule(.{
            .target = target,
            .optimize = optimize,
        }),
        .linkage = .dynamic,
    });

    shim.link_gc_sections = false;

    const shim_cflags = blk: {
        var flags = std.ArrayList([]const u8).initCapacity(b.allocator, 10) catch unreachable;
        flags.append(b.allocator, "-std=c17") catch unreachable;
        flags.append(b.allocator, "-Wall") catch unreachable;
        flags.append(b.allocator, "-Wextra") catch unreachable;
        flags.append(b.allocator, "-Wno-null-pointer-subtraction") catch unreachable;
        flags.append(b.allocator, "-Wno-missing-field-initializers") catch unreachable;
        flags.append(b.allocator, "-D_POSIX_C_SOURCE=200809L") catch unreachable;
        flags.append(b.allocator, "-DH2O_USE_LIBUV=0") catch unreachable;

        if (is_debug) {
            flags.append(b.allocator, "-DCLJ_DEBUG=1") catch unreachable;
        } else {
            flags.append(b.allocator, "-DCLJ_DEBUG=0") catch unreachable;
        }

        if (is_linux) {
            flags.append(b.allocator, "-D_GNU_SOURCE") catch unreachable;
        } else if (is_macos) {
            flags.append(b.allocator, "-D_DARWIN_C_SOURCE") catch unreachable;
        }

        break :blk flags.toOwnedSlice(b.allocator) catch unreachable;
    };

    for ([_][]const u8{ "shim.c", "route_path.c", "proxy.c", "client.c" }) |source| {
        shim.root_module.addCSourceFile(.{
            .file = b.path(b.fmt("../src/shim/{s}", .{source})),
            .flags = shim_cflags,
        });
    }

    shim.root_module.addIncludePath(b.path("../src/shim"));

    const h2o_lib = h2o_dep.artifact("h2o-evloop");
    shim.root_module.addIncludePath(h2o_lib.getEmittedIncludeTree());

    shim.root_module.linkLibrary(h2o_lib);

    shim.root_module.link_libc = true;
    shim.root_module.linkSystemLibrary("pthread", .{});
    shim.root_module.linkSystemLibrary("dl", .{});
    shim.root_module.linkSystemLibrary("m", .{});

    const install_path = std.fmt.allocPrint(
        b.allocator,
        "{s}/{s}",
        .{ target_config.dir_name, target_config.lib_name },
    ) catch unreachable;

    const install_lib = b.addInstallFileWithDir(
        shim.getEmittedBin(),
        .prefix,
        install_path,
    );
    b.getInstallStep().dependOn(&install_lib.step);

    const mkdir_cmd = b.addSystemCommand(&[_][]const u8{
        "mkdir",
        "-p",
    });
    mkdir_cmd.addArg(std.fmt.allocPrint(
        b.allocator,
        "{s}/resources/{s}",
        .{ target_config.dir_name, target_config.dir_name },
    ) catch unreachable);
    mkdir_cmd.step.dependOn(&install_lib.step);

    const cp_cmd = b.addSystemCommand(&[_][]const u8{
        "cp",
        "-v",
    });
    cp_cmd.addArg(std.fmt.allocPrint(
        b.allocator,
        "zig-out/{s}/{s}",
        .{ target_config.dir_name, target_config.lib_name },
    ) catch unreachable);
    cp_cmd.addArg(std.fmt.allocPrint(
        b.allocator,
        "{s}/resources/{s}/",
        .{ target_config.dir_name, target_config.dir_name },
    ) catch unreachable);
    cp_cmd.step.dependOn(&mkdir_cmd.step);
    b.getInstallStep().dependOn(&cp_cmd.step);

    shim.installHeader(b.path("../src/shim/shim.h"), "shim.h");
}
