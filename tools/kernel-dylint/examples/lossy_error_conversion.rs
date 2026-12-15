#![cfg_attr(dylint_lib = "kernel_dylint", deny(kernel_lossy_error_conversion))]
#![deny(unfulfilled_lint_expectations)]
#![allow(dead_code)]

mod error {
    use std::fmt;

    struct KernelError;

    impl KernelError {
        fn generic(_: impl ToString) -> Self {
            Self
        }
    }

    impl fmt::Display for KernelError {
        fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("kernel error")
        }
    }

    type ErrorAlias = KernelError;

    fn catches_existing_kernel_error(result: Result<(), ErrorAlias>) -> Result<(), KernelError> {
        #[cfg_attr(dylint_lib = "kernel_dylint", expect(kernel_lossy_error_conversion))]
        let result = result.map_err(|error| ErrorAlias::generic(error.to_string()));
        result
    }

    fn ignores_other_error(error: std::io::Error) -> KernelError {
        KernelError::generic(error.to_string())
    }

    fn ignores_message() -> KernelError {
        KernelError::generic("missing data")
    }

    fn ignores_added_context(error: KernelError) -> KernelError {
        KernelError::generic(format!("failed to read data: {error}"))
    }

    fn ignores_other_constructor(error: KernelError) -> KernelError {
        struct Other;

        impl Other {
            fn generic(message: String) -> KernelError {
                KernelError::generic(message)
            }
        }

        Other::generic(error.to_string())
    }
}

fn main() {}
