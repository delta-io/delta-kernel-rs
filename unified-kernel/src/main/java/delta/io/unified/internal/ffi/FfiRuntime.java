package delta.io.unified.internal.ffi;

import delta.io.unified.internal.ffi.ExternResult;


import jnr.ffi.LibraryLoader;
import jnr.ffi.Platform;
import jnr.ffi.Runtime;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.function.Function;

import jnr.ffi.Pointer;

import delta.io.unified.exceptions.LibraryLoadException;
import delta.io.unified.internal.ffi.bindings.DeltaKernelLib;
import delta.io.unified.internal.ffi.bindings.FrameEventFn;

/**
 * Singleton holder for the FFI-bound {@link DeltaKernelLib}.
 *
 * <p>Loads {@code libkernel_helpers.so}, an out-parameter shim that wraps
 * the kernel's struct-by-value {@code ExternResult} returns (which FFI
 * 2.2.16 cannot consume). The shim is {@code RUNPATH=$ORIGIN}-linked to
 * {@code libdelta_kernel_ffi.so}, so the dynamic linker resolves the kernel
 * iff both files sit in the same directory.
 *
 * <p>The kernel library has no {@code DT_SONAME}. When the libraries come from the JAR
 * or from separate directories, the loader stages them together so the linker can
 * resolve the shim's {@code DT_NEEDED} entry relative to {@code $ORIGIN}.
 *
 * <p><b>WARNING -- single-loader invariant.</b> The kernel library must be
 * {@code dlopen}ed exactly once per JVM. Two distinct {@code dlopen} images of the
 * same kernel library would mean two copies of the Rust {@code static}s
 * (allocator, registries, tracing subscribers, etc.); calling {@code free_*}
 * from one image on a handle vended by the other corrupts the heap.
 */
public class FfiRuntime {

    private static final String KERNEL_LIB_NAME = "libdelta_kernel_ffi.so";
    private static final String SHIM_LIB_NAME = "libkernel_helpers.so";

    /** Developer build output relative to the JVM cwd (Maven's target/ tree). */
    private static final String SHIM_DEV_PATH = "target/native-ffi/" + SHIM_LIB_NAME;

    /**
     * Lazy native-lib holder: the kernel + shim are loaded only when {@link #lib()}
     * or {@link #runtime()} is first invoked, not when {@link FfiRuntime} is class-loaded.
     * This preserves service providers's
     * defensive lazy-init posture: ServiceLoader instantiates every registered
     * provider during discovery, and any classloading that touches {@code FfiRuntime.LIB}
     * eagerly (e.g. an inner class referencing a static initializer) would defeat
     * that defense and crash JVMs that did not opt into the FFI backend.
     */
    private static final class Holder {
        static final DeltaKernelLib LIB =
            LibraryLoader.create(DeltaKernelLib.class).load(stageShimNextToKernel());
        static final Runtime RUNTIME = Runtime.getRuntime(LIB);
    }

    protected FfiRuntime() {}

    /**
     * Maven packages the libraries staged by {@code build-native.sh} under
     * {@code /native/<os>-<arch>/} for the build host ({@code linux-x86_64} or
     * {@code linux-aarch64}).
     *
     * <p>FFI's {@code Platform} normalizes JVM architecture aliases such as
     * {@code amd64} to the matching resource directory name, {@code x86_64}.
     *
     * <p>Computed on demand rather than held in a static field: {@link FfiRuntime} must
     * stay loadable without initializing the native libraries, so JVMs that never
     * opted into the FFI backend do not fault during {@code ServiceLoader} discovery
     * (see {@link Holder}).
     */
    private static String platformDir() {
        Platform platform = Platform.getNativePlatform();
        return "/native/" + platform.getOS() + "-" + platform.getCPU() + "/";
    }

    /** @return the loaded FFI proxy bound to the kernel's C ABI. */
    public static DeltaKernelLib lib() {
        return Holder.LIB;
    }

    /** Registers a callback for synchronous Rust call-frame lifecycle events. */
    public static synchronized boolean enableFrameReporting(FrameEventFn callback) {
        return Holder.LIB.kernel_enable_frame_reporting(callback);
    }

    /** @return FFI runtime tied to {@link #lib()} -- needed when allocating native structs. */
    public static Runtime runtime() {
        return Holder.RUNTIME;
    }

    /**
     * Resolve the shim, returning a path co-located with the kernel so the shim's
     * {@code $ORIGIN}-relative {@code DT_NEEDED} for {@code libdelta_kernel_ffi.so}
     * resolves. Strategies, in order:
     *
     * <ol>
     *   <li>Use the shim specified by {@code NATIVE_KERNEL_HELPERS_LIB_PATH}.
     *   <li>Otherwise, look for the shim built by {@code build-native.sh} at
     *       {@code target/native-ffi/libkernel_helpers.so}.
     *   <li>Prebuilt jar resource (default production path). Extracts both
     *       {@code libdelta_kernel_ffi.so} and {@code libkernel_helpers.so} from
     *       this platform's {@code /native/<os>-<arch>/} directory (see
     *       {@link #platformDir()}) into a fresh temp dir.
     * </ol>
     * For either filesystem lookup, if {@code NATIVE_KERNEL_LIB_PATH} points to a kernel
     * in a different directory from the shim, stage both files together before loading.
     */
    private static String stageShimNextToKernel() {
        File envShim = resolveShimFromEnv();
        File envKernel = resolveKernelFromEnv();
        if (envShim != null) {
            if (envKernel != null && !envShim.getParentFile().equals(envKernel.getParentFile())) {
                return colocate(envKernel, envShim);
            }
            return envShim.getAbsolutePath();
        }
        File devShim = new File(SHIM_DEV_PATH);
        if (devShim.exists()) {
            File abs = devShim.getAbsoluteFile();
            if (envKernel != null && !abs.getParentFile().equals(envKernel.getParentFile())) {
                return colocate(envKernel, abs);
            }
            return abs.getAbsolutePath();
        }
        return extractFromJar();
    }

    private static File resolveShimFromEnv() {
        String envPath = System.getenv("NATIVE_KERNEL_HELPERS_LIB_PATH");
        return envPath == null ? null : new File(envPath).getAbsoluteFile();
    }

    private static File resolveKernelFromEnv() {
        String envPath = System.getenv("NATIVE_KERNEL_LIB_PATH");
        if (envPath == null) {
            return null;
        }
        File f = new File(envPath).getAbsoluteFile();
        return f.exists() ? f : null;
    }

    private static String colocate(File kernel, File shim) {
        try {
            Path stagingDir = Files.createTempDirectory("kernel-kernel-");
            stagingDir.toFile().deleteOnExit();
            Path stagedKernel = stagingDir.resolve(KERNEL_LIB_NAME);
            stagedKernel.toFile().deleteOnExit();
            Path stagedShim = stagingDir.resolve(SHIM_LIB_NAME);
            stagedShim.toFile().deleteOnExit();
            Files.copy(kernel.toPath(), stagedKernel, StandardCopyOption.COPY_ATTRIBUTES);
            Files.copy(shim.toPath(), stagedShim, StandardCopyOption.COPY_ATTRIBUTES);
            return stagedShim.toString();
        } catch (IOException e) {
            throw new LibraryLoadException(
                "FFI backend: failed to stage kernel + shim into a shared directory", e);
        }
    }

    /**
     * Extract both libraries from the prebuilt jar's {@code /native/<os>-<arch>/}
     * resources into a fresh temp directory. The shim's {@code $ORIGIN}-relative
     * {@code DT_NEEDED} entry resolves to the colocated kernel.
     */
    private static String extractFromJar() {
        String platformDir = platformDir();
        try (InputStream kernelIs =
                 FfiRuntime.class.getResourceAsStream(platformDir + KERNEL_LIB_NAME);
             InputStream shimIs =
                 FfiRuntime.class.getResourceAsStream(platformDir + SHIM_LIB_NAME)) {
            if (kernelIs == null || shimIs == null) {
                throw new LibraryLoadException(
                    "FFI backend: cannot locate " + KERNEL_LIB_NAME + " or " + SHIM_LIB_NAME
                        + " in the JAR under " + platformDir + ". To build a JAR for Linux "
                        + "x86_64 or aarch64, run './build-native.sh && mvn verify' from "
                        + "unified-kernel/ on the target architecture. To use existing libraries, "
                        + "set NATIVE_KERNEL_LIB_PATH to the full path of " + KERNEL_LIB_NAME
                        + " and NATIVE_KERNEL_HELPERS_LIB_PATH to the full path of "
                        + SHIM_LIB_NAME + ".");
            }
            Path stagingDir = Files.createTempDirectory("kernel-kernel-");
            stagingDir.toFile().deleteOnExit();
            Path stagedKernel = stagingDir.resolve(KERNEL_LIB_NAME);
            stagedKernel.toFile().deleteOnExit();
            Path stagedShim = stagingDir.resolve(SHIM_LIB_NAME);
            stagedShim.toFile().deleteOnExit();
            try (FileOutputStream out = new FileOutputStream(stagedKernel.toFile())) {
                kernelIs.transferTo(out);
            }
            try (FileOutputStream out = new FileOutputStream(stagedShim.toFile())) {
                shimIs.transferTo(out);
            }
            return stagedShim.toString();
        } catch (IOException e) {
            throw new LibraryLoadException(
                "FFI backend: failed to extract kernel + shim from prebuilt jar", e);
        }
    }
}
