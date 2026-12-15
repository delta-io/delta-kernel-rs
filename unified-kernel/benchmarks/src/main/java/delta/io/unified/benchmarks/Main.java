package delta.io.unified.benchmarks;

import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.options.CommandLineOptions;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/** Selects DAT workloads and forwards JMH options to the benchmark runner. */
public final class Main {
    private Main() {}

    /** Runs selected workloads, or lists them with {@code --list}. */
    public static void main(String[] args) throws Exception {
        boolean list = false;
        String filter = "";
        List<String> jmhArgs = new ArrayList<>();
        for (int i = 0; i < args.length; i++) {
            if (args[i].equals("--list")) list = true;
            else if (args[i].equals("--filter")) {
                if (++i == args.length)
                    throw new IllegalArgumentException("--filter requires a substring");
                filter = args[i];
            } else jmhArgs.add(args[i]);
        }
        Path root =
                Path.of(
                                System.getenv()
                                        .getOrDefault(
                                                "KERNEL_BENCH_WORKLOAD_DIR",
                                                "benchmarks/workloads/benchmarks"))
                        .toAbsolutePath()
                        .normalize();
        Path registry =
                Path.of(
                                System.getenv()
                                        .getOrDefault(
                                                "KERNEL_BENCH_REGISTRY",
                                                "benchmarks/bench-registry.json"))
                        .toAbsolutePath()
                        .normalize();
        String selection = filter;
        List<Workloads.Case> cases =
                Workloads.load(root, registry, System.getenv("BENCH_TAGS")).stream()
                        .filter(c -> c.name().contains(selection))
                        .toList();
        if (cases.isEmpty()) throw new IllegalArgumentException("No workloads matched");
        if (list) {
            cases.forEach(c -> System.out.println(c.name()));
            return;
        }
        CommandLineOptions commandLine = new CommandLineOptions(jmhArgs.toArray(String[]::new));
        if (commandLine.shouldHelp()) {
            commandLine.showHelp();
            return;
        }
        if (commandLine.getThreads().hasValue() && commandLine.getThreads().get() != 1) {
            throw new IllegalArgumentException("Only one benchmark thread is supported");
        }
        System.setProperty("kernel.bench.workloads", root.toString());
        System.setProperty("kernel.bench.registry", registry.toString());
        Options options =
                new OptionsBuilder()
                        .parent(commandLine)
                        .include("^" + KernelBenchmark.class.getName() + "\\.execute$")
                        .param(
                                "caseName",
                                cases.stream().map(Workloads.Case::name).toArray(String[]::new))
                        .jvmArgsAppend(
                                "--add-opens=java.base/java.nio=ALL-UNNAMED",
                                "--enable-native-access=ALL-UNNAMED",
                                "-Dkernel.bench.workloads=" + root,
                                "-Dkernel.bench.registry=" + registry)
                        .shouldFailOnError(true)
                        .build();
        new Runner(options).run();
    }
}
