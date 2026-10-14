// Command analyze reconstructs per-run metrics and compares paired policies.
package main

import (
	"encoding/csv"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"github.com/clawud/budgetflow/internal/analysis"
	"github.com/clawud/budgetflow/internal/cli"
	"github.com/clawud/budgetflow/internal/workload"
)

type options struct {
	mode string

	scenario      string
	records       string
	events        []string
	agentStatus   string
	gatewayStatus string
	taskStreams   string
	budget        string
	output        string
	csvDir        string

	batchRoot     string
	baselineRoot  string
	candidateRoot string
	baseline      string
	candidate     string
	metric        string
	effect        string
	seed          uint64
	resamples     int
	confidence    float64
}

type pathsFlag []string

func (p *pathsFlag) String() string { return strings.Join(*p, ",") }
func (p *pathsFlag) Set(path string) error {
	if path == "" {
		return errors.New("empty path")
	}
	*p = append(*p, path)
	return nil
}

type pairedReport struct {
	Metric           string                   `json:"metric"`
	Effect           string                   `json:"effect"`
	Baseline         string                   `json:"baseline"`
	Candidate        string                   `json:"candidate"`
	Repetitions      []int                    `json:"repetitions"`
	BaselineValues   []float64                `json:"baseline_values"`
	CandidateValues  []float64                `json:"candidate_values"`
	BaselineSummary  analysis.ValueSummary    `json:"baseline_summary"`
	CandidateSummary analysis.ValueSummary    `json:"candidate_summary"`
	Bootstrap        analysis.BootstrapResult `json:"bootstrap"`
}

func main() {
	var opts options
	var eventPaths pathsFlag
	flag.StringVar(&opts.mode, "mode", "run", "run or paired")
	flag.StringVar(&opts.scenario, "scenario", "", "scenario used by the run")
	flag.StringVar(&opts.records, "records", "", "workload records JSONL")
	flag.Var(&eventPaths, "events", "tunnel event JSONL; repeat for agent and gateway")
	flag.StringVar(&opts.agentStatus, "agent-status", "", "agent status JSONL")
	flag.StringVar(&opts.gatewayStatus, "gateway-status", "", "gateway status JSONL")
	flag.StringVar(&opts.taskStreams, "task-streams", "", "optional verified task-stream mapping JSON array")
	flag.StringVar(&opts.budget, "budget", "2MiB", "connection budget used by the run")
	flag.StringVar(&opts.output, "output", "", "write JSON metrics to this file")
	flag.StringVar(&opts.csvDir, "csv-dir", "", "write plot-ready tasks.csv and streams.csv")
	flag.StringVar(&opts.batchRoot, "batch-root", "", "scenario/profile directory containing policy runs")
	flag.StringVar(&opts.baselineRoot, "baseline-root", "", "optional separate root containing baseline policy runs")
	flag.StringVar(&opts.candidateRoot, "candidate-root", "", "optional separate root containing candidate policy runs")
	flag.StringVar(&opts.baseline, "baseline", "static-large", "baseline policy")
	flag.StringVar(&opts.candidate, "candidate", "adaptive", "candidate policy")
	flag.StringVar(&opts.metric, "metric", "task:ssh:p95_duration_us", "metric selector")
	flag.StringVar(&opts.effect, "effect", "difference", "difference or ratio")
	flag.Uint64Var(&opts.seed, "seed", 1, "bootstrap seed")
	flag.IntVar(&opts.resamples, "resamples", 10000, "bootstrap resamples")
	flag.Float64Var(&opts.confidence, "confidence", 0.95, "bootstrap confidence level")
	flag.Parse()
	opts.events = eventPaths

	var err error
	switch opts.mode {
	case "run":
		err = runOne(os.Stdout, opts)
	case "paired":
		err = runPaired(os.Stdout, opts)
	default:
		err = fmt.Errorf("analyze: unknown mode %q", opts.mode)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func runOne(out io.Writer, opts options) error {
	if opts.scenario == "" || opts.records == "" || len(opts.events) == 0 ||
		opts.agentStatus == "" || opts.gatewayStatus == "" {
		return errors.New("analyze: scenario, records, events and both status logs are required")
	}
	scenario, err := workload.LoadScenario(opts.scenario)
	if err != nil {
		return err
	}
	recordFile, err := os.Open(opts.records)
	if err != nil {
		return err
	}
	records, err := analysis.LoadRecords(recordFile)
	_ = recordFile.Close()
	if err != nil {
		return err
	}

	var eventFiles []*os.File
	var eventReaders []io.Reader
	for _, path := range opts.events {
		file, err := os.Open(path)
		if err != nil {
			closeFiles(eventFiles)
			return err
		}
		eventFiles = append(eventFiles, file)
		eventReaders = append(eventReaders, file)
	}
	events, err := analysis.LoadEvents(eventReaders...)
	closeFiles(eventFiles)
	if err != nil {
		return err
	}
	agentStatus, err := loadStatus(opts.agentStatus)
	if err != nil {
		return err
	}
	gatewayStatus, err := loadStatus(opts.gatewayStatus)
	if err != nil {
		return err
	}
	budget, err := parseSize(opts.budget)
	if err != nil {
		return err
	}
	var taskStreams []analysis.TaskStreamMapping
	if opts.taskStreams != "" {
		file, err := os.Open(opts.taskStreams)
		if err != nil {
			return err
		}
		taskStreams, err = analysis.LoadTaskStreams(file)
		_ = file.Close()
		if err != nil {
			return err
		}
	}
	metrics, err := analysis.AnalyzeRun(analysis.MetricInput{
		Scenario: scenario, Records: records, Events: events, MemoryBudget: budget,
		AgentStatus: &agentStatus, GatewayStatus: &gatewayStatus,
		TaskStreams: taskStreams,
	})
	if err != nil {
		return err
	}
	if opts.csvDir != "" {
		if err := writeCSV(opts.csvDir, metrics); err != nil {
			return err
		}
	}
	if opts.output != "" {
		file, err := os.OpenFile(opts.output, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
		if err != nil {
			return err
		}
		if err := writeIndentedJSON(file, metrics); err != nil {
			_ = file.Close()
			return err
		}
		if err := file.Close(); err != nil {
			return err
		}
	}
	return writeIndentedJSON(out, metrics)
}

func runPaired(out io.Writer, opts options) error {
	if opts.effect == "" {
		opts.effect = "difference"
	}
	if opts.baselineRoot == "" {
		opts.baselineRoot = opts.batchRoot
	}
	if opts.candidateRoot == "" {
		opts.candidateRoot = opts.batchRoot
	}
	if opts.baselineRoot == "" || opts.candidateRoot == "" || opts.baseline == "" ||
		opts.candidate == "" || opts.metric == "" {
		return errors.New("analyze: policy roots, baseline, candidate and metric are required")
	}
	baseline, candidate, repetitions, err := loadPairedValuesFromRoots(
		opts.baselineRoot, opts.candidateRoot, opts.baseline, opts.candidate, opts.metric)
	if err != nil {
		return err
	}
	var bootstrap analysis.BootstrapResult
	switch opts.effect {
	case "difference":
		bootstrap, err = analysis.PairedBootstrap(baseline, candidate, opts.seed, opts.resamples, opts.confidence)
	case "ratio":
		bootstrap, err = analysis.PairedBootstrapRatio(baseline, candidate, opts.seed, opts.resamples, opts.confidence)
	default:
		return fmt.Errorf("analyze: unknown effect %q", opts.effect)
	}
	if err != nil {
		return err
	}
	baselineSummary, err := analysis.SummarizeValues(baseline)
	if err != nil {
		return err
	}
	candidateSummary, err := analysis.SummarizeValues(candidate)
	if err != nil {
		return err
	}
	return writeIndentedJSON(out, pairedReport{
		Metric: opts.metric, Effect: opts.effect, Baseline: opts.baseline, Candidate: opts.candidate,
		Repetitions: repetitions, BaselineValues: baseline, CandidateValues: candidate,
		BaselineSummary: baselineSummary, CandidateSummary: candidateSummary,
		Bootstrap: bootstrap,
	})
}

func loadPairedValues(root, baselinePolicy, candidatePolicy, selector string) ([]float64, []float64, []int, error) {
	return loadPairedValuesFromRoots(root, root, baselinePolicy, candidatePolicy, selector)
}

func loadPairedValuesFromRoots(baselineRoot, candidateRoot, baselinePolicy, candidatePolicy,
	selector string) ([]float64, []float64, []int, error) {
	baseline, err := validMetrics(filepath.Join(baselineRoot, baselinePolicy), selector)
	if err != nil {
		return nil, nil, nil, err
	}
	candidate, err := validMetrics(filepath.Join(candidateRoot, candidatePolicy), selector)
	if err != nil {
		return nil, nil, nil, err
	}
	if len(baseline) == 0 || len(baseline) != len(candidate) {
		return nil, nil, nil, errors.New("analyze: policies do not have the same non-empty repetition set")
	}
	var repetitions []int
	for repetition := range baseline {
		if _, ok := candidate[repetition]; !ok {
			return nil, nil, nil, fmt.Errorf("analyze: candidate is missing repetition %d", repetition)
		}
		repetitions = append(repetitions, repetition)
	}
	for repetition := range candidate {
		if _, ok := baseline[repetition]; !ok {
			return nil, nil, nil, fmt.Errorf("analyze: baseline is missing repetition %d", repetition)
		}
	}
	sort.Ints(repetitions)
	baselineValues := make([]float64, 0, len(repetitions))
	candidateValues := make([]float64, 0, len(repetitions))
	for _, repetition := range repetitions {
		baselineValues = append(baselineValues, baseline[repetition])
		candidateValues = append(candidateValues, candidate[repetition])
	}
	return baselineValues, candidateValues, repetitions, nil
}

func validMetrics(policyDir, selector string) (map[int]float64, error) {
	entries, err := os.ReadDir(policyDir)
	if err != nil {
		return nil, err
	}
	values := make(map[int]float64)
	for _, entry := range entries {
		if !entry.IsDir() || !strings.HasPrefix(entry.Name(), "rep-") {
			continue
		}
		repetition, err := strconv.Atoi(strings.TrimPrefix(entry.Name(), "rep-"))
		if err != nil {
			return nil, err
		}
		attempts, err := os.ReadDir(filepath.Join(policyDir, entry.Name()))
		if err != nil {
			return nil, err
		}
		found := false
		for _, attempt := range attempts {
			if !attempt.IsDir() || !strings.HasPrefix(attempt.Name(), "attempt-") {
				continue
			}
			dir := filepath.Join(policyDir, entry.Name(), attempt.Name())
			var manifest struct {
				Status string `json:"status"`
			}
			if err := readJSON(filepath.Join(dir, "manifest.json"), &manifest); err != nil {
				return nil, err
			}
			if manifest.Status != "valid" {
				continue
			}
			if found {
				return nil, fmt.Errorf("analyze: multiple valid attempts for %s", entry.Name())
			}
			var metrics analysis.RunMetrics
			if err := readJSON(filepath.Join(dir, "analysis.json"), &metrics); err != nil {
				return nil, err
			}
			value, err := analysis.MetricValue(metrics, selector)
			if err != nil {
				return nil, fmt.Errorf("%s %s: %w", filepath.Base(policyDir), entry.Name(), err)
			}
			values[repetition] = value
			found = true
		}
	}
	return values, nil
}

func writeCSV(dir string, metrics analysis.RunMetrics) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	taskFile, err := os.OpenFile(filepath.Join(dir, "tasks.csv"), os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	tasks := csv.NewWriter(taskFile)
	_ = tasks.Write([]string{"task", "kind", "operations", "completed", "censored", "failures", "bytes", "active_seconds", "goodput_bps", "median_duration_us", "p95_duration_us", "p99_duration_us", "max_duration_us"})
	for _, task := range metrics.Tasks {
		_ = tasks.Write([]string{
			task.Task, task.Kind, strconv.Itoa(task.Operations), strconv.Itoa(task.Completed),
			strconv.Itoa(task.Censored), strconv.Itoa(task.Failures), strconv.FormatInt(task.Bytes, 10),
			formatFloat(task.ActiveSeconds), formatFloat(task.GoodputBitsPerSecond),
			strconv.FormatInt(task.MedianDurationUS, 10), strconv.FormatInt(task.P95DurationUS, 10),
			strconv.FormatInt(task.P99DurationUS, 10), strconv.FormatInt(task.MaxDurationUS, 10),
		})
	}
	tasks.Flush()
	taskErr := errors.Join(tasks.Error(), taskFile.Close())
	if taskErr != nil {
		return taskErr
	}

	streamFile, err := os.OpenFile(filepath.Join(dir, "streams.csv"), os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	streams := csv.NewWriter(streamFile)
	_ = streams.Write([]string{"role", "stream_id", "task", "target", "active_seconds", "bytes_received", "bytes_consumed", "peak_buffered", "mean_buffered", "p95_buffered", "buffer_byte_seconds", "peak_commitment", "mean_commitment", "p95_commitment", "commitment_byte_seconds", "max_commitment_share", "max_budget_share", "p95_queue_age_us", "blocked_seconds", "blocked_ratio", "peak_window", "final_window", "window_increases", "window_decreases", "window_resets", "direction_changes", "residual_authorization"})
	for _, stream := range metrics.Streams {
		_ = streams.Write([]string{
			stream.Role, strconv.FormatUint(uint64(stream.StreamID), 10), stream.Task, stream.Target,
			formatFloat(stream.ActiveSeconds), strconv.FormatUint(stream.BytesReceived, 10), strconv.FormatUint(stream.BytesConsumed, 10),
			strconv.FormatUint(stream.PeakBuffered, 10), formatFloat(stream.MeanBuffered), strconv.FormatUint(stream.P95Buffered, 10),
			formatFloat(stream.BufferByteSeconds),
			strconv.FormatUint(stream.PeakCommitment, 10), formatFloat(stream.MeanCommitment), strconv.FormatUint(stream.P95Commitment, 10),
			formatFloat(stream.CommitmentByteSeconds), formatFloat(stream.MaxCommitmentShare),
			formatFloat(stream.MaxBudgetShare), strconv.FormatInt(stream.P95QueueAgeUS, 10),
			formatFloat(stream.BlockedSeconds), formatFloat(stream.BlockedRatio),
			strconv.FormatUint(stream.PeakWindow, 10), strconv.FormatUint(stream.FinalWindow, 10),
			strconv.Itoa(stream.WindowIncreases), strconv.Itoa(stream.WindowDecreases),
			strconv.Itoa(stream.WindowResets), strconv.Itoa(stream.DirectionChanges),
			strconv.FormatUint(stream.ResidualAuthorization, 10),
		})
	}
	streams.Flush()
	if err := errors.Join(streams.Error(), streamFile.Close()); err != nil {
		return err
	}

	seriesFile, err := os.OpenFile(filepath.Join(dir, "series.csv"), os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	series := csv.NewWriter(seriesFile)
	_ = series.Write([]string{"offset_us", "event", "role", "stream_id", "task", "buffered", "commitment", "window", "budget", "age_us", "reason"})
	for _, point := range metrics.Series {
		_ = series.Write([]string{
			strconv.FormatInt(point.OffsetUS, 10), point.Event, point.Role,
			strconv.FormatUint(uint64(point.StreamID), 10), point.Task,
			strconv.FormatUint(point.Buffered, 10), strconv.FormatUint(point.Commitment, 10),
			strconv.FormatUint(point.Window, 10),
			strconv.FormatUint(point.Budget, 10), strconv.FormatInt(point.AgeUS, 10), point.Reason,
		})
	}
	series.Flush()
	return errors.Join(series.Error(), seriesFile.Close())
}

func loadStatus(path string) (analysis.StatusSnapshot, error) {
	file, err := os.Open(path)
	if err != nil {
		return analysis.StatusSnapshot{}, err
	}
	defer file.Close()
	return analysis.LoadStatus(file)
}

func parseSize(raw string) (uint64, error) {
	var size cli.ByteSize
	if err := size.Set(raw); err != nil {
		return 0, err
	}
	return uint64(size), nil
}

func readJSON(path string, value any) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()
	return json.NewDecoder(file).Decode(value)
}

func writeIndentedJSON(out io.Writer, value any) error {
	encoder := json.NewEncoder(out)
	encoder.SetIndent("", "  ")
	return encoder.Encode(value)
}

func closeFiles(files []*os.File) {
	for _, file := range files {
		_ = file.Close()
	}
}

func formatFloat(value float64) string { return strconv.FormatFloat(value, 'g', -1, 64) }
func formatRep(repetition int) string  { return fmt.Sprintf("rep-%03d", repetition) }
func formatAttempt(attempt int) string { return fmt.Sprintf("attempt-%03d", attempt) }
