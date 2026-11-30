#![allow(dead_code)]

use delta_kernel::expressions::Predicate;
use delta_kernel::schema::{DataType, StructField};

pub fn direct_calls() {
    let _ = StructField::new("a", DataType::INTEGER, true); // expect: kernel_named_nullability
    let _ = StructField::new("a", DataType::INTEGER, false); // expect: kernel_named_nullability
    let _ = Predicate::literal(true); // expect: kernel_predicate_constant
    let _ = Predicate::literal(false); // expect: kernel_predicate_constant
}

pub fn aliases() {
    use delta_kernel::expressions::Predicate as Pred;
    use delta_kernel::schema::StructField as Field;

    let _ = Field::new("a", DataType::INTEGER, true); // expect: kernel_named_nullability
    let _ = Pred::literal(true); // expect: kernel_predicate_constant
}

pub fn preferred_and_runtime(nullable: bool, value: bool) {
    let _ = StructField::new("a", DataType::INTEGER, nullable);
    let _ = StructField::nullable("a", DataType::INTEGER);
    let _ = StructField::not_null("a", DataType::INTEGER);
    let _ = Predicate::literal(value);
    let _ = Predicate::TRUE;
    let _ = Predicate::FALSE;
}

#[allow(kernel_named_nullability)]
pub fn intentional_constructor_test() {
    let _ = StructField::new("a", DataType::INTEGER, true);
}

mod lookalikes {
    use delta_kernel::schema::DataType;

    struct StructField;
    impl StructField {
        fn new(_: &str, _: DataType, _: bool) -> Self {
            Self
        }
    }

    struct Predicate;
    impl Predicate {
        fn literal(_: bool) -> Self {
            Self
        }
    }

    fn calls() {
        let _ = StructField::new("a", DataType::INTEGER, true);
        let _ = Predicate::literal(true);
    }
}

macro_rules! generated {
    () => {
        let _ = StructField::new("a", DataType::INTEGER, true);
        let _ = Predicate::literal(true);
    };
}

pub fn generated_code() {
    generated!();
}
