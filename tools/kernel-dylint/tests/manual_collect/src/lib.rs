#![allow(dead_code)]

use delta_kernel::KernelResult;
use itertools::Itertools;

type Rows<T> = Vec<T>;
type ItemResult = KernelResult<i32>;

fn identity(input: &mut impl Iterator<Item = String>) -> Vec<String> {
    let mut output = Vec::new();
    // expect-next: kernel_manual_by_ref_collect
    for item in input.by_ref() {
        output.push(item);
    }
    output
}

fn scalar_map(input: &mut impl Iterator<Item = i32>) -> Vec<i64> {
    let mut output = Vec::new();
    // expect-next: kernel_manual_by_ref_collect
    for item in input.by_ref() {
        output.push((item + 1) as i64);
    }
    output
}

fn default_alias(input: &mut impl Iterator<Item = i32>) -> Rows<i32> {
    let mut output: Rows<_> = Default::default();
    // expect-next: kernel_manual_by_ref_collect
    for item in input.by_ref() {
        output.push(item);
    }
    output
}

fn vec_default(input: &mut impl Iterator<Item = i32>) -> Vec<i32> {
    let mut output = Vec::default();
    // expect-next: kernel_manual_by_ref_collect
    for item in Iterator::by_ref(input) {
        output.push(item);
    }
    output
}

fn standard_result(
    input: &mut impl Iterator<Item = Result<String, &'static str>>,
) -> Result<Vec<String>, &'static str> {
    let mut output = Vec::new();
    // expect-next: kernel_manual_by_ref_collect
    for item in input.by_ref() {
        output.push(item?);
    }
    Ok(output)
}

fn kernel_result(input: &mut impl Iterator<Item = ItemResult>) -> KernelResult<Rows<i32>> {
    let mut output = Rows::new();
    // expect-next: kernel_manual_by_ref_collect
    for item in input.by_ref() {
        output.push(item?);
    }
    Ok(output)
}

struct ResultStream<I>(I);

struct Listing {
    summary: usize,
    add_files: Vec<i32>,
}

impl<I: Iterator<Item = ItemResult>> Iterator for ResultStream<I> {
    type Item = ItemResult;

    fn next(&mut self) -> Option<Self::Item> {
        self.0.next()
    }
}

impl<I: Iterator<Item = ItemResult>> ResultStream<I> {
    fn listing(mut self) -> KernelResult<Listing> {
        let mut add_files: Vec<i32> = Vec::new();
        // expect-next: kernel_manual_by_ref_collect
        for item in self.by_ref() {
            add_files.push(item?);
        }
        let summary = self.into_summary()?;
        Ok(Listing { summary, add_files })
    }

    fn into_summary(self) -> KernelResult<usize> {
        Ok(0)
    }
}

fn preallocated(input: &mut impl Iterator<Item = i32>) -> Vec<i32> {
    let mut output = Vec::with_capacity(32);
    for item in input.by_ref() {
        output.push(item);
    }
    output
}

fn nonempty(input: &mut impl Iterator<Item = i32>) -> Vec<i32> {
    let mut output = vec![1];
    for item in input.by_ref() {
        output.push(item);
    }
    output
}

fn retained_mutation(input: &mut impl Iterator<Item = i32>) -> Vec<i32> {
    let mut output = Vec::new();
    for item in input.by_ref() {
        output.push(item);
    }
    output.push(0);
    output
}

fn retained_inspection(input: &mut impl Iterator<Item = i32>) -> Listing {
    let mut output = Vec::new();
    for item in input.by_ref() {
        output.push(item);
    }
    let summary = output.len();
    Listing {
        summary,
        add_files: output,
    }
}

fn retained_capture(input: &mut impl Iterator<Item = i32>) -> Listing {
    let mut output = Vec::new();
    for item in input.by_ref() {
        output.push(item);
    }
    let summary = (|| output.len())();
    Listing {
        summary,
        add_files: output,
    }
}

fn closure_body(input: &mut impl Iterator<Item = i32>) -> Vec<i32> {
    (|| {
        let mut output = Vec::new();
        for item in input.by_ref() {
            output.push(item);
        }
        output
    })()
}

fn extra_work(input: &mut impl Iterator<Item = i32>, count: &mut usize) -> Vec<i32> {
    let mut output = Vec::new();
    for item in input.by_ref() {
        *count += 1;
        output.push(item);
    }
    output
}

fn extra_push(input: &mut impl Iterator<Item = i32>) -> Vec<i32> {
    let mut output = Vec::new();
    for item in input.by_ref() {
        output.push(item);
        output.push(0);
    }
    output
}

fn inspects_output(input: &mut impl Iterator<Item = usize>) -> Vec<usize> {
    let mut output = Vec::new();
    for item in input.by_ref() {
        output.push(item + output.len());
    }
    output
}

fn early_break(input: &mut impl Iterator<Item = i32>) -> Vec<i32> {
    let mut output = Vec::new();
    for item in input.by_ref() {
        if item == 0 {
            break;
        }
        output.push(item);
    }
    output
}

fn skip_item(input: &mut impl Iterator<Item = i32>) -> Vec<i32> {
    let mut output = Vec::new();
    for item in input.by_ref() {
        if item == 0 {
            continue;
        }
        output.push(item);
    }
    output
}

#[allow(unused_labels)]
fn labelled(input: &mut impl Iterator<Item = i32>) -> Vec<i32> {
    let mut output = Vec::new();
    'collect: for item in input.by_ref() {
        output.push(item);
    }
    output
}

fn mapping_call(input: &mut impl Iterator<Item = i32>) -> Vec<i32> {
    let mut output = Vec::new();
    for item in input.by_ref() {
        output.push(item.abs());
    }
    output
}

fn closure(input: &mut impl Iterator<Item = i32>) -> Vec<Box<dyn Fn() -> i32>> {
    let mut output = Vec::new();
    for item in input.by_ref() {
        output.push(Box::new(move || item) as Box<dyn Fn() -> i32>);
    }
    output
}

fn option_item(input: &mut impl Iterator<Item = Option<i32>>) -> Option<Vec<i32>> {
    let mut output = Vec::new();
    for item in input.by_ref() {
        output.push(item?);
    }
    Some(output)
}

fn plain_into_iterator(input: Vec<i32>) -> Vec<i32> {
    let mut output = Vec::new();
    for item in input {
        output.push(item);
    }
    output
}

fn plain_iterator(input: impl Iterator<Item = i32>) -> Vec<i32> {
    let mut output = Vec::new();
    for item in input {
        output.push(item);
    }
    output
}

fn factory() -> Vec<i32> {
    let mut output = Vec::new();
    for item in (0..3).by_ref() {
        output.push(item);
    }
    output
}

fn repeated_constant(input: &mut impl Iterator<Item = i32>) -> Vec<i32> {
    let mut output = Vec::new();
    for _item in input.by_ref() {
        output.push(1);
    }
    output
}

fn reference_mapping<'a>(input: &mut impl Iterator<Item = &'a i32>) -> Vec<i32> {
    let mut output = Vec::new();
    for item in input.by_ref() {
        output.push(*item + 1);
    }
    output
}

fn not_adjacent(input: &mut impl Iterator<Item = i32>) -> Vec<i32> {
    let mut output = Vec::new();
    let _retained = String::new();
    for item in input.by_ref() {
        output.push(item);
    }
    output
}

macro_rules! push {
    ($output:ident, $item:ident) => {
        $output.push($item)
    };
}

macro_rules! identity {
    ($value:expr) => {
        $value
    };
}

fn macro_initializer(input: &mut impl Iterator<Item = i32>) -> Vec<i32> {
    let mut output = identity!(Vec::new());
    for item in input.by_ref() {
        output.push(item);
    }
    output
}

fn macro_source(input: &mut impl Iterator<Item = i32>) -> Vec<i32> {
    let mut output = Vec::new();
    for item in identity!(input.by_ref()) {
        output.push(item);
    }
    output
}

fn macro_value(input: &mut impl Iterator<Item = i32>) -> Vec<i32> {
    let mut output = Vec::new();
    for item in input.by_ref() {
        output.push(identity!(item));
    }
    output
}

fn macro_push(input: &mut impl Iterator<Item = i32>) -> Vec<i32> {
    let mut output = Vec::new();
    for item in input.by_ref() {
        push!(output, item);
    }
    output
}

mod lookalike {
    #[derive(Default)]
    pub struct Vec(std::vec::Vec<i32>);

    impl Vec {
        pub fn new() -> Self {
            Self::default()
        }

        pub fn push(&mut self, item: i32) {
            self.0.push(item);
        }
    }

    pub fn collect(input: &mut impl Iterator<Item = i32>) -> Vec {
        let mut output = Vec::new();
        for item in input.by_ref() {
            output.push(item);
        }
        output
    }
}

struct ByRefLookalike(std::ops::Range<i32>);

impl ByRefLookalike {
    fn by_ref(&mut self) -> &mut std::ops::Range<i32> {
        &mut self.0
    }
}

fn unrelated_by_ref(input: &mut ByRefLookalike) -> Vec<i32> {
    let mut output = Vec::new();
    for item in input.by_ref() {
        output.push(item);
    }
    output
}

fn preferred_map(input: &mut impl Iterator<Item = i32>) -> Vec<i64> {
    input.by_ref().map(|item| (item + 1) as i64).collect()
}

fn preferred_results(input: &mut impl Iterator<Item = ItemResult>) -> KernelResult<Vec<i32>> {
    Ok(input.by_ref().try_collect()?)
}

#[cfg(test)]
mod tests {
    use delta_kernel::KernelError;

    use super::*;

    #[test]
    fn collection_preserves_values_and_borrowed_iterator_state() {
        let mut items = [2, 4, 6].into_iter();
        assert_eq!(preferred_map(&mut items), vec![3, 5, 7]);
        assert_eq!(items.next(), None);

        let mut items = [Ok(2), Ok(4)].into_iter();
        assert_eq!(preferred_results(&mut items).unwrap(), vec![2, 4]);
        assert!(items.next().is_none());
    }

    #[test]
    fn try_collect_preserves_first_error_and_unconsumed_items() {
        for collect in [kernel_result, preferred_results] {
            let mut items = [
                Ok(2),
                Err(KernelError::generic("first failure")),
                Ok(7),
                Err(KernelError::generic("later failure")),
            ]
            .into_iter();
            let error = collect(&mut items).unwrap_err();
            assert!(error.to_string().contains("first failure"));
            assert_eq!(items.next().unwrap().unwrap(), 7);
            assert!(
                items
                    .next()
                    .unwrap()
                    .unwrap_err()
                    .to_string()
                    .contains("later failure")
            );
            assert!(items.next().is_none());
        }
    }
}
