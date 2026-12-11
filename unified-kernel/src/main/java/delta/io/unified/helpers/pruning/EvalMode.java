package delta.io.unified.helpers.pruning;

/**
 * Tells {@link OpaqueEvalHandler#evaluate} how to interpret each arg slot. The
 * backend picks the mode by which kernel callback fired ({@code eval_pred_rows}
 * vs {@code eval_pred_stats}); see {@link OpaqueEvalHandler} for the per-arg shapes.
 */
public enum EvalMode {
    /** Per-row evaluation against a data batch (one value per data row). */
    ROW,

    /** Per-file evaluation against a stats batch (one row per file). */
    STATS
}
