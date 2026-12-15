package delta.io.unified.expressions;

import java.util.List;
import java.util.Objects;
import java.util.Optional;

/** Kernel predicates. Inverted comparisons are represented as Not(Binary(...)), as in Rust. */
public sealed interface Predicate {
    enum BinaryOp { LESS_THAN, GREATER_THAN, EQUAL, DISTINCT, IN }
    enum UnaryOp { IS_NULL }
    enum JunctionOp { AND, OR }

    record BooleanExpression(Expression expression) implements Predicate {
        public BooleanExpression { Objects.requireNonNull(expression, "expression"); }
    }
    record Not(Predicate predicate) implements Predicate {
        public Not { Objects.requireNonNull(predicate, "predicate"); }
    }
    record Unary(UnaryOp op, Expression expression) implements Predicate {
        public Unary {
            Objects.requireNonNull(op, "op");
            Objects.requireNonNull(expression, "expression");
        }
    }
    record Binary(BinaryOp op, Expression left, Expression right) implements Predicate {
        public Binary {
            Objects.requireNonNull(op, "op");
            Objects.requireNonNull(left, "left");
            Objects.requireNonNull(right, "right");
        }
    }
    record Junction(JunctionOp op, List<Predicate> predicates) implements Predicate {
        public Junction {
            Objects.requireNonNull(op, "op");
            predicates = List.copyOf(predicates);
        }
    }
    /** An opaque operator with optional engine-provided evaluation. */
    record Opaque(String name, List<Expression> expressions,
            Optional<delta.io.unified.helpers.pruning.OpaqueEvalContext> evaluator)
            implements Predicate {
        public Opaque(String name, List<Expression> expressions) {
            this(name, expressions, Optional.empty());
        }

        public Opaque {
            Objects.requireNonNull(name, "name");
            expressions = List.copyOf(expressions);
            Objects.requireNonNull(evaluator, "evaluator");
        }
    }
}
