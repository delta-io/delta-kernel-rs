use delta_kernel::KernelError;

pub fn production_classification(error: KernelError) -> bool {
    let error = match error {
        KernelError::Backtraced { source, .. } => *source,
        error => error,
    };
    matches!(error, KernelError::Schema(_))
}

#[cfg(test)]
mod tests {
    use std::backtrace::Backtrace;

    use delta_kernel::KernelError as ErrorAlias;

    use super::*;

    fn wrapped(count: usize) -> KernelError {
        let mut error = KernelError::schema("needle");
        for _ in 0..count {
            error = KernelError::Backtraced {
                source: Box::new(error),
                backtrace: Box::new(Backtrace::disabled()),
            };
        }
        error
    }

    #[test]
    fn unwrapped_kind_assertion() {
        let error = wrapped(0);
        // expect-next: kernel_manual_backtrace_peel
        let error = match error {
            KernelError::Backtraced { source, .. } => *source,
            error => error,
        };
        assert!(matches!(error, KernelError::Schema(_)));
    }

    #[test]
    fn aliased_kind_assertion() {
        let error = wrapped(1);
        // expect-next: kernel_manual_backtrace_peel
        let peeled = match error {
            ErrorAlias::Backtraced { source: inner, .. } => *inner,
            other => other,
        };
        assert!(matches!(peeled, ErrorAlias::Schema(_)));
    }

    #[test]
    fn borrowed_recursive_classification() {
        let error = wrapped(2);
        // expect-next: kernel_manual_backtrace_peel
        let mut variant = &error;
        while let KernelError::Backtraced { source, .. } = variant {
            variant = source;
        }
        assert!(matches!(variant, KernelError::Schema(_)));
        assert!(matches!(error, KernelError::Backtraced { .. }));
    }

    #[test]
    fn aliased_borrowed_classification() {
        let error = wrapped(1);
        // expect-next: kernel_manual_backtrace_peel
        let mut variant = &error;
        while let ErrorAlias::Backtraced { source: inner, .. } = variant {
            variant = inner;
        }
        assert!(matches!(variant, ErrorAlias::Schema(_)));
    }

    #[test]
    fn deliberate_one_layer_keeps_an_inner_wrapper() {
        let error = wrapped(2);
        let peeled = match error {
            KernelError::Backtraced { source, .. } => *source,
            error => error,
        };
        assert!(matches!(peeled, KernelError::Backtraced { .. }));
    }

    fn owned_escape(error: KernelError) -> (KernelError, usize) {
        let peeled = match error {
            KernelError::Backtraced { source, .. } => *source,
            error => error,
        };
        (peeled, 7)
    }

    #[test]
    fn returned_owner_is_not_a_borrowed_rewrite() {
        let (error, tag) = owned_escape(wrapped(1));
        assert!(matches!(error, KernelError::Schema(_)));
        assert_eq!(tag, 7);
    }

    #[test]
    fn payload_moves_are_not_borrowed_assertions() {
        let error = wrapped(1);
        let peeled = match error {
            KernelError::Backtraced { source, .. } => *source,
            error => error,
        };
        let KernelError::Schema(message) = peeled else {
            panic!("expected schema error");
        };
        assert_eq!(message, "needle");
    }

    #[test]
    fn captured_bindings_are_omitted() {
        let error = wrapped(1);
        let peeled = match error {
            KernelError::Backtraced { source, .. } => *source,
            error => error,
        };
        let inspect = || matches!(peeled, KernelError::Schema(_));
        assert!(inspect());
    }

    #[test]
    fn a_reassigned_borrow_is_omitted() {
        let error = wrapped(1);
        let other = KernelError::file_not_found("other");
        let mut variant = &error;
        while let KernelError::Backtraced { source, .. } = variant {
            variant = source;
        }
        assert!(matches!(variant, KernelError::Schema(_)));
        variant = &other;
        assert!(matches!(variant, KernelError::FileNotFound(_)));
    }

    #[test]
    fn intervening_declarations_are_omitted() {
        let error = wrapped(2);
        let mut variant = &error;
        let mut count = 0;
        while let KernelError::Backtraced { source, .. } = variant {
            count += 1;
            variant = source;
        }
        assert_eq!(count, 2);
        assert!(matches!(variant, KernelError::Schema(_)));
    }

    #[test]
    fn extra_loop_work_is_omitted() {
        let error = wrapped(2);
        let mut count = 0;
        let mut variant = &error;
        while let KernelError::Backtraced { source, .. } = variant {
            count += 1;
            variant = source;
        }
        assert_eq!(count, 2);
        assert!(matches!(variant, KernelError::Schema(_)));
    }

    #[test]
    fn formatting_uses_are_conservatively_omitted() {
        let error = wrapped(1);
        let peeled = match error {
            KernelError::Backtraced { source, .. } => *source,
            error => error,
        };
        assert!(peeled.to_string().contains("needle"));
    }

    mod unrelated {
        pub enum KernelError {
            Backtraced { source: Box<Self> },
            Schema(()),
        }
    }

    use unrelated::KernelError as Lookalike;

    #[test]
    fn same_named_variants_are_unrelated() {
        let error = Lookalike::Backtraced {
            source: Box::new(Lookalike::Schema(())),
        };
        let peeled = match error {
            Lookalike::Backtraced { source } => *source,
            error => error,
        };
        assert!(matches!(peeled, Lookalike::Schema(_)));
    }

    macro_rules! generated {
        ($error:expr) => {{
            let peeled = match $error {
                KernelError::Backtraced { source, .. } => *source,
                error => error,
            };
            assert!(matches!(peeled, KernelError::Schema(_)));
        }};
    }

    macro_rules! forwarded {
        ($expression:expr) => {
            $expression
        };
    }

    #[test]
    fn macro_generated_match_is_omitted() {
        generated!(wrapped(1));
    }

    #[test]
    fn macro_forwarded_match_is_omitted() {
        let error = wrapped(1);
        let peeled = forwarded!(match error {
            KernelError::Backtraced { source, .. } => *source,
            error => error,
        });
        assert!(matches!(peeled, KernelError::Schema(_)));
    }

    #[test]
    fn canonical_helper_preserves_kind_message_and_owner() {
        let expected_message = KernelError::schema("needle").to_string();
        for count in 0..=2 {
            let error = wrapped(count);
            let normalized = error.without_backtrace();
            assert!(matches!(normalized, KernelError::Schema(_)));
            assert_eq!(normalized.to_string(), expected_message);
            if count > 0 {
                assert!(matches!(error, KernelError::Backtraced { .. }));
            }
        }
    }
}
