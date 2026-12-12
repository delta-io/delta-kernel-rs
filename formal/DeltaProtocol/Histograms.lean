import DeltaProtocol.Reconstruction

/-!
Version Checksum File Schema defines file-size and deleted-record histograms over reconciled
live files. Bins partition a list of nonnegative measurements; each bin records count and sum.
The proofs below justify combining independently computed batches without losing or duplicating
measurements. Decoding signed-long fields and interpreting Add/DV payloads are separate obligations.
-/

namespace DeltaProtocol

/-- Adds the file-count and byte totals of disjoint collections. -/
def addTotals (left right : Nat × Nat) : Nat × Nat :=
  (left.1 + right.1, left.2 + right.2)

/-- Filtering and its complement partition every measurement exactly once. -/
theorem fileSizeTotals_partition (keep : Nat → Bool) (values : List Nat) :
    addTotals (fileSizeTotals (values.filter keep))
      (fileSizeTotals (values.filter fun value => !keep value)) = fileSizeTotals values := by
  induction values with
  | nil => rfl
  | cons value rest partitionRest =>
    have counts := congrArg Prod.fst partitionRest
    have bytes := congrArg Prod.snd partitionRest
    simp only [addTotals] at counts bytes
    cases selected : keep value <;>
      simp [selected, fileSizeTotals, addTotals] <;> omega

/-- Histogram bins are half-open intervals; all values above the final boundary share one bin.

`upperBounds` excludes the initial zero. Each step removes its bin before processing the rest,
so no measurement can appear twice, including values exactly on a boundary.
-/
def histogramBins : List Nat → List Nat → List (Nat × Nat)
  | [], values => [fileSizeTotals values]
  | upper :: rest, values =>
    fileSizeTotals (values.filter fun value => decide (value < upper)) ::
      histogramBins rest (values.filter fun value => !decide (value < upper))

/-- Every boundary list produces exactly one more bin than there are upper bounds. -/
theorem histogramBins_length (upperBounds values : List Nat) :
    (histogramBins upperBounds values).length = upperBounds.length + 1 := by
  induction upperBounds generalizing values with
  | nil => rfl
  | cons upper rest binsRest => simp [histogramBins, binsRest]

/-- Incremental accumulation by disjoint batches gives the same histogram as full accumulation. -/
theorem histogramBins_append (upperBounds first second : List Nat) :
    histogramBins upperBounds (first ++ second) =
      List.zipWith addTotals (histogramBins upperBounds first)
        (histogramBins upperBounds second) := by
  induction upperBounds generalizing first second with
  | nil => simp [histogramBins, fileSizeTotals_append, addTotals]
  | cons upper rest combineRest =>
    simp [histogramBins, List.filter_append, fileSizeTotals_append, combineRest, addTotals]

/-- Sums a histogram's count and measurement totals. -/
def sumBins : List (Nat × Nat) → Nat × Nat
  | [] => (0, 0)
  | bin :: rest => addTotals bin (sumBins rest)

/-- Induction over the interval partition conserves both the total file count and total bytes. -/
theorem histogramBins_conserve (upperBounds values : List Nat) :
    sumBins (histogramBins upperBounds values) = fileSizeTotals values := by
  induction upperBounds generalizing values with
  | nil => simp [histogramBins, sumBins, addTotals]
  | cons upper rest conserveRest =>
    simp only [histogramBins, sumBins, conserveRest]
    exact fileSizeTotals_partition (fun value => decide (value < upper)) values

/-- The decoded optional file-size histogram from the checksum schema. -/
structure FileSizeHistogram where
  sortedBinBoundaries : List Nat
  fileCounts : List Nat
  totalBytes : List Nat
  deriving DecidableEq, Repr

/-- Supplied bins must use sorted boundaries starting at zero and exactly match live file sizes.

Nondecreasing boundaries permit empty intervals. Equal boundaries cannot duplicate files because
their half-open interval is empty. The protocol does not require a fixed boundary sequence.
-/
def FileSizeHistogram.validForSizes (histogram : FileSizeHistogram) (sizes : List Nat) : Bool :=
  let bins := histogramBins histogram.sortedBinBoundaries.tail sizes
  histogram.sortedBinBoundaries.head? == some 0 &&
  decide (histogram.sortedBinBoundaries.Pairwise (· ≤ ·)) &&
  histogram.fileCounts == bins.map Prod.fst && histogram.totalBytes == bins.map Prod.snd

/-- The protocol fixes these nine upper boundaries for ten deleted-record count bins. -/
def deletedRecordUpperBounds : List Nat :=
  [1, 10, 100, 1000, 10000, 100000, 1000000, 10000000, 2147483647]

/-- Deleted-record histograms count every live file, including files with no deletion vector. -/
def deletedRecordCounts (counts : List Nat) : List Nat :=
  (histogramBins deletedRecordUpperBounds counts).map Prod.fst

end DeltaProtocol
