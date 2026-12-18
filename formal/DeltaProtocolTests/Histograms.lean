import DeltaProtocol.Histograms

/-! Boundary cases for the checksum's half-open size and fixed deleted-record bins. -/

namespace DeltaProtocol.Tests.Histograms

private theorem exact_boundaries_enter_the_following_bin :
    histogramBins [10, 100] [0, 9, 10, 99, 100] = [(2, 9), (2, 109), (1, 100)] := by decide

private theorem zero_deletions_and_large_deletions_have_distinct_bins :
    deletedRecordCounts [0, 1, 9, 10, 99, 2147483646, 2147483647] =
      [1, 2, 2, 0, 0, 0, 0, 0, 1, 1] := by decide

private theorem empty_intervals_cannot_duplicate_files :
    histogramBins [100, 100] [99, 100] = [(1, 99), (0, 0), (1, 100)] := by decide

end DeltaProtocol.Tests.Histograms
