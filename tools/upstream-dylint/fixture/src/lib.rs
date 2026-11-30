//! Applying the owned-vector conversion suggestion would prevent later reuse.
//!
//! ```compile_fail
//! let values = vec![String::from("a")];
//! std::process::Command::new("unused").args(values);
//! assert_eq!(values.len(), 1);
//! ```

#![allow(dead_code)]

use std::cell::RefCell;
use std::path::{Path, PathBuf};
use std::process::Command;

use serde::ser::{Serialize, SerializeStruct, Serializer};

fn conversion_candidates(path: &Path) -> PathBuf {
    let _ = Command::new("unused").args(["a", "b"].iter()); // expect: unnecessary_conversion_for_trait
    path.join(Path::new("child")) // expect: unnecessary_conversion_for_trait
}

fn conversion_preferred(path: &Path) -> PathBuf {
    let _ = Command::new("unused").args(["a", "b"]);
    path.join("child")
}

fn read_only_borrow(cell: &RefCell<u32>) -> u32 {
    *cell.borrow_mut() // expect: unnecessary_borrow_mut
}

fn mutation_needs_exclusive_borrow(cell: &RefCell<u32>) {
    *cell.borrow_mut() += 1;
}

fn shared_borrow(cell: &RefCell<u32>) -> u32 {
    *cell.borrow()
}

struct Context {
    index: usize,
    label: String,
}

struct RedundantContext<'a> {
    context: &'a Context, // expect: redundant_reference
}

impl RedundantContext<'_> {
    fn index(&self) -> usize {
        self.context.index
    }
}

struct OwnedContextValue {
    index: usize,
}

struct NonCopyContext<'a> {
    context: &'a Context,
}

impl NonCopyContext<'_> {
    fn label(&self) -> &str {
        &self.context.label
    }
}

struct SharedLifetime<'a> {
    context: &'a Context,
    label: &'a str,
}

impl SharedLifetime<'_> {
    fn index(&self) -> usize {
        self.context.index
    }
}

fn stale_statement() -> u32 {
    let value = 1;
    // expect-next: commented_out_code
    // let unused_value = 2;
    value
}

fn ordinary_comment() -> u32 {
    // The value is a protocol version.
    1
}

fn descriptive_field_label() -> u32 {
    // expect-next: commented_out_code
    // domainMetadata.domain
    1
}

struct WrongLength(u8, u8);

impl Serialize for WrongLength {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut state = serializer.serialize_struct("WrongLength", 1)?; // expect: wrong_serialize_struct_arg
        state.serialize_field("first", &self.0)?;
        state.serialize_field("second", &self.1)?;
        state.end()
    }
}

struct CorrectLength(u8, u8);

impl Serialize for CorrectLength {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut state = serializer.serialize_struct("CorrectLength", 2)?;
        state.serialize_field("first", &self.0)?;
        state.serialize_field("second", &self.1)?;
        state.end()
    }
}

fn changes_before_error(value: &mut i32) -> Result<(), &'static str> {
    *value = -1;
    Err("rejected")
}

fn discarded_error(value: &mut i32) {
    let _ = changes_before_error(value); // expect-effects: non_local_effect_before_unhandled_error
}

fn propagated_error(value: &mut i32) -> Result<(), &'static str> {
    changes_before_error(value)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unwrap_chain_and_preferred_have_the_same_success_value() {
        let input = Some(&[3, 5][..]);
        let value = input.unwrap().get(1).unwrap(); // expect: collapsible_unwrap
        assert_eq!(*value, 5);
        assert_eq!(input.and_then(|values| values.get(1)), Some(value));
    }

    #[test]
    fn intermediate_expect_keeps_useful_failure_context() {
        let input = Some(&[3, 5][..]);
        assert_eq!(*input.expect("missing test input").get(1).unwrap(), 5);
    }

    #[test]
    fn different_error_types_keep_their_boundaries() {
        let input: Result<&str, std::io::Error> = Ok("7");
        assert_eq!(input.unwrap().parse::<u32>().unwrap(), 7);
    }

    fn result_to_option_candidate<'a>(input: Result<&'a [u8], &'static str>) -> &'a u8 {
        input.unwrap().get(1).unwrap() // expect: collapsible_unwrap
    }

    #[test]
    fn collapsing_result_to_option_loses_error_context() {
        let original =
            std::panic::catch_unwind(|| result_to_option_candidate(Err("lookup failed")));
        let collapsed = std::panic::catch_unwind(|| {
            Err::<&[u8], _>("lookup failed")
                .ok()
                .and_then(|values| values.first())
                .unwrap()
        });
        let original = original.unwrap_err().downcast::<String>().unwrap();
        let collapsed = collapsed.unwrap_err();
        let collapsed = collapsed
            .downcast_ref::<String>()
            .map(String::as_str)
            .or_else(|| collapsed.downcast_ref::<&str>().copied())
            .unwrap();
        assert!(original.contains("lookup failed"));
        assert!(!collapsed.contains("lookup failed"));
    }

    #[test]
    fn borrowed_vector_is_needed_after_command_construction() {
        let values = vec![String::from("a")];
        let mut command = Command::new("unused");
        command.args(values.iter()); // expect: unnecessary_conversion_for_trait
        assert_eq!(values.len(), 1);
        assert_eq!(command.get_args().count(), 1);
    }

    fn path_consumer(path: impl AsRef<Path>) -> PathBuf {
        path.as_ref().to_path_buf()
    }

    #[test]
    fn moving_tempdir_into_generic_path_argument_drops_directory_early() {
        let directory = tempfile::tempdir().unwrap();
        let path = path_consumer(directory.path()); // expect: unnecessary_conversion_for_trait
        assert!(path.exists());
        let same_path = path_consumer(directory);
        assert_eq!(same_path, path);
        assert!(!path.exists());
    }

    #[test]
    fn preferred_operations_preserve_values() {
        let cell = RefCell::new(7);
        assert_eq!(shared_borrow(&cell), 7);
        mutation_needs_exclusive_borrow(&cell);
        assert_eq!(*cell.borrow(), 8);
        assert_eq!(
            conversion_preferred(Path::new("root")),
            PathBuf::from("root/child")
        );
        assert_eq!(
            serde_json::to_string(&CorrectLength(3, 5)).unwrap(),
            "{\"first\":3,\"second\":5}"
        );
    }

    #[test]
    fn question_mark_propagates_error_without_rolling_back_state() {
        let mut value = 0;
        assert_eq!(propagated_error(&mut value), Err("rejected"));
        assert_eq!(value, -1);
    }
}
