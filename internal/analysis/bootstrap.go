package analysis

import (
	"errors"
	"math"
	"math/rand/v2"
	"slices"
)

// BootstrapResult is a paired estimate and percentile confidence interval for
// candidate minus baseline.
type BootstrapResult struct {
	Pairs      int     `json:"pairs"`
	Resamples  int     `json:"resamples"`
	Confidence float64 `json:"confidence"`
	Estimate   float64 `json:"estimate"`
	Lower      float64 `json:"lower"`
	Upper      float64 `json:"upper"`
}

// ValueSummary is the descriptive distribution reported for one policy.
type ValueSummary struct {
	Count  int     `json:"count"`
	Median float64 `json:"median"`
	Q1     float64 `json:"q1"`
	Q3     float64 `json:"q3"`
	IQR    float64 `json:"iqr"`
	P95    float64 `json:"p95"`
}

// SummarizeValues reports the pre-registered descriptive statistics.
func SummarizeValues(values []float64) (ValueSummary, error) {
	if len(values) == 0 {
		return ValueSummary{}, errors.New("analysis: no values to summarize")
	}
	sorted := append([]float64(nil), values...)
	for _, value := range sorted {
		if math.IsNaN(value) || math.IsInf(value, 0) {
			return ValueSummary{}, errors.New("analysis: non-finite summary value")
		}
	}
	slices.Sort(sorted)
	q1 := floatPercentile(sorted, 0.25)
	q3 := floatPercentile(sorted, 0.75)
	return ValueSummary{
		Count: len(sorted), Median: medianFloat(sorted), Q1: q1, Q3: q3,
		IQR: q3 - q1, P95: floatPercentile(sorted, 0.95),
	}, nil
}

// PairedBootstrap bootstraps the median paired difference. Pairing preserves
// run-to-run environmental variation shared by both policies.
func PairedBootstrap(baseline, candidate []float64, seed uint64, resamples int,
	confidence float64) (BootstrapResult, error) {
	if len(baseline) == 0 || len(baseline) != len(candidate) || resamples <= 0 ||
		confidence <= 0 || confidence >= 1 {
		return BootstrapResult{}, errors.New("analysis: invalid paired bootstrap input")
	}
	differences := make([]float64, len(baseline))
	for i := range baseline {
		if math.IsNaN(baseline[i]) || math.IsInf(baseline[i], 0) ||
			math.IsNaN(candidate[i]) || math.IsInf(candidate[i], 0) {
			return BootstrapResult{}, errors.New("analysis: non-finite paired bootstrap value")
		}
		differences[i] = candidate[i] - baseline[i]
	}
	return bootstrapEffects(differences, seed, resamples, confidence), nil
}

// PairedBootstrapRatio bootstraps the median candidate/baseline ratio, used
// for inter-stream slowdown against an isolated run.
func PairedBootstrapRatio(baseline, candidate []float64, seed uint64, resamples int,
	confidence float64) (BootstrapResult, error) {
	if len(baseline) == 0 || len(baseline) != len(candidate) || resamples <= 0 ||
		confidence <= 0 || confidence >= 1 {
		return BootstrapResult{}, errors.New("analysis: invalid paired ratio bootstrap input")
	}
	ratios := make([]float64, len(baseline))
	for i := range baseline {
		if baseline[i] == 0 || math.IsNaN(baseline[i]) || math.IsInf(baseline[i], 0) ||
			math.IsNaN(candidate[i]) || math.IsInf(candidate[i], 0) {
			return BootstrapResult{}, errors.New("analysis: invalid paired ratio value")
		}
		ratios[i] = candidate[i] / baseline[i]
	}
	return bootstrapEffects(ratios, seed, resamples, confidence), nil
}

func bootstrapEffects(effects []float64, seed uint64, resamples int, confidence float64) BootstrapResult {
	result := BootstrapResult{
		Pairs: len(effects), Resamples: resamples, Confidence: confidence,
		Estimate: medianFloat(effects),
	}
	rng := rand.New(rand.NewPCG(seed, 0x9E3779B97F4A7C15))
	distribution := make([]float64, resamples)
	sample := make([]float64, len(effects))
	for i := 0; i < resamples; i++ {
		for j := range sample {
			sample[j] = effects[rng.Uint64N(uint64(len(effects)))]
		}
		distribution[i] = medianFloat(sample)
	}
	slices.Sort(distribution)
	alpha := (1 - confidence) / 2
	result.Lower = floatPercentile(distribution, alpha)
	result.Upper = floatPercentile(distribution, 1-alpha)
	return result
}

func medianFloat(values []float64) float64 {
	copyOfValues := append([]float64(nil), values...)
	slices.Sort(copyOfValues)
	middle := len(copyOfValues) / 2
	if len(copyOfValues)%2 == 1 {
		return copyOfValues[middle]
	}
	return (copyOfValues[middle-1] + copyOfValues[middle]) / 2
}

func floatPercentile(sorted []float64, q float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	index := int(math.Ceil(q*float64(len(sorted)))) - 1
	if index < 0 {
		index = 0
	}
	if index >= len(sorted) {
		index = len(sorted) - 1
	}
	return sorted[index]
}
