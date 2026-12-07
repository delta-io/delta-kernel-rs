package delta.io.unified.expressions;

import java.util.List;
import java.util.Objects;

/** Kernel expression variants supported by the pinned predicate-construction FFI. */
public sealed interface Expression {
    record Literal(Scalar value) implements Expression {
        public Literal { Objects.requireNonNull(value, "value"); }
    }

    record Column(List<String> path) implements Expression {
        public Column { path = List.copyOf(path); }
    }

    record PredicateExpression(Predicate predicate) implements Expression {
        public PredicateExpression { Objects.requireNonNull(predicate, "predicate"); }
    }
}
