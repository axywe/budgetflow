// Package experiment plans and executes reproducible experiment batches.
package experiment

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
)

const manifestName = "manifest.json"

// ErrAttemptsExhausted means at least one pair never produced a valid run.
var ErrAttemptsExhausted = errors.New("experiment: validity attempts exhausted")

// Status is the durable state of one run attempt.
type Status string

const (
	// StatusRunning means an attempt started but did not finish.
	StatusRunning Status = "running"
	// StatusValid means every pre-registered run gate passed.
	StatusValid Status = "valid"
	// StatusInvalid means the run completed but a validity gate failed.
	StatusInvalid Status = "invalid"
	// StatusError means infrastructure failed before a usable run completed.
	StatusError Status = "error"
)

// PlanConfig identifies one paired batch.
type PlanConfig struct {
	OutputRoot  string
	Scenario    string
	Profile     string
	Policies    []string
	Repetitions int
	Seed        uint64
	Fingerprint string
}

// Run is one policy/repetition attempt in execution order.
type Run struct {
	Scenario    string `json:"scenario"`
	Profile     string `json:"profile"`
	Policy      string `json:"policy"`
	Repetition  int    `json:"repetition"`
	Attempt     int    `json:"attempt"`
	Dir         string `json:"dir"`
	Fingerprint string `json:"fingerprint"`
}

// Manifest is the durable result of one attempt.
type Manifest struct {
	Status      Status `json:"status"`
	Scenario    string `json:"scenario,omitempty"`
	Profile     string `json:"profile,omitempty"`
	Policy      string `json:"policy,omitempty"`
	Repetition  int    `json:"repetition,omitempty"`
	Attempt     int    `json:"attempt,omitempty"`
	StartedAt   string `json:"started_at,omitempty"`
	FinishedAt  string `json:"finished_at,omitempty"`
	Error       string `json:"error,omitempty"`
	Fingerprint string `json:"fingerprint,omitempty"`
}

// Result is the outcome returned by a run executor.
type Result struct {
	Status Status
	Error  string
}

// RunExecutor executes one planned run.
type RunExecutor interface {
	Run(context.Context, Run) (Result, error)
}

// Plan returns incomplete runs in deterministic randomised policy order.
// Valid attempts are skipped; every other prior attempt is retained and the
// next attempt receives a new immutable directory.
func Plan(cfg PlanConfig) ([]Run, error) {
	if cfg.OutputRoot == "" || !safeName(cfg.Scenario) || !safeName(cfg.Profile) || !safeName(cfg.Fingerprint) ||
		cfg.Repetitions <= 0 || len(cfg.Policies) == 0 || cfg.Fingerprint == "" {
		return nil, errors.New("experiment: incomplete or unsafe plan configuration")
	}
	seen := make(map[string]bool, len(cfg.Policies))
	for _, policy := range cfg.Policies {
		if !safeName(policy) || seen[policy] {
			return nil, fmt.Errorf("experiment: unsafe or duplicate policy %q", policy)
		}
		seen[policy] = true
	}

	var runs []Run
	for repetition := 1; repetition <= cfg.Repetitions; repetition++ {
		order := append([]string(nil), cfg.Policies...)
		rng := rand.New(rand.NewPCG(cfg.Seed+uint64(repetition), 0x9E3779B97F4A7C15))
		for i := len(order) - 1; i > 0; i-- {
			j := int(rng.Uint64N(uint64(i + 1)))
			order[i], order[j] = order[j], order[i]
		}
		for _, policy := range order {
			repDir := filepath.Join(cfg.OutputRoot, cfg.Scenario, cfg.Profile, "inputs-"+cfg.Fingerprint, policy,
				fmt.Sprintf("rep-%03d", repetition))
			valid, attempt, err := attemptState(repDir, cfg.Fingerprint)
			if err != nil {
				return nil, err
			}
			if valid {
				continue
			}
			attempt++
			runs = append(runs, Run{
				Scenario: cfg.Scenario, Profile: cfg.Profile, Policy: policy,
				Repetition: repetition, Attempt: attempt,
				Dir:         filepath.Join(repDir, fmt.Sprintf("attempt-%03d", attempt)),
				Fingerprint: cfg.Fingerprint,
			})
		}
	}
	return runs, nil
}

func attemptState(repDir, fingerprint string) (valid bool, latest int, err error) {
	entries, err := os.ReadDir(repDir)
	if os.IsNotExist(err) {
		return false, 0, nil
	}
	if err != nil {
		return false, 0, err
	}
	for _, entry := range entries {
		if !entry.IsDir() || !strings.HasPrefix(entry.Name(), "attempt-") {
			continue
		}
		n, err := strconv.Atoi(strings.TrimPrefix(entry.Name(), "attempt-"))
		if err != nil || n <= 0 {
			return false, 0, fmt.Errorf("experiment: malformed attempt directory %q", entry.Name())
		}
		if n > latest {
			latest = n
		}
		raw, err := os.ReadFile(filepath.Join(repDir, entry.Name(), manifestName))
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return false, 0, err
		}
		var manifest Manifest
		if err := json.Unmarshal(raw, &manifest); err != nil {
			return false, 0, fmt.Errorf("experiment: decode %s: %w", entry.Name(), err)
		}
		if manifest.Status == StatusValid && manifest.Fingerprint == fingerprint {
			valid = true
		}
	}
	return valid, latest, nil
}

// WriteManifest atomically replaces the manifest in dir.
func WriteManifest(dir string, manifest Manifest) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	raw, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	temp := filepath.Join(dir, manifestName+".tmp")
	if err := os.WriteFile(temp, raw, 0o600); err != nil {
		return err
	}
	if err := os.Rename(temp, filepath.Join(dir, manifestName)); err != nil {
		_ = os.Remove(temp)
		return err
	}
	return nil
}

// Execute runs a plan sequentially. Invalid experimental data does not stop
// the batch; infrastructure errors do.
func Execute(ctx context.Context, runs []Run, executor RunExecutor) error {
	for _, run := range runs {
		if err := ctx.Err(); err != nil {
			return err
		}
		result, err := executor.Run(ctx, run)
		if err != nil {
			return err
		}
		if result.Status != StatusValid && result.Status != StatusInvalid {
			return fmt.Errorf("experiment: run returned terminal status %q", result.Status)
		}
	}
	return nil
}

// ExecuteUntilValid replans after each pass, retaining invalid attempts and
// retrying them in new directories until all pairs are valid or maxAttempts
// is reached.
func ExecuteUntilValid(ctx context.Context, cfg PlanConfig, executor RunExecutor, maxAttempts int) error {
	if maxAttempts <= 0 {
		return errors.New("experiment: max attempts must be positive")
	}
	for {
		runs, err := Plan(cfg)
		if err != nil {
			return err
		}
		if len(runs) == 0 {
			return nil
		}
		executable := runs[:0]
		for _, run := range runs {
			if run.Attempt <= maxAttempts {
				executable = append(executable, run)
			}
		}
		if len(executable) == 0 {
			return fmt.Errorf("%w: no valid result after %d attempts", ErrAttemptsExhausted, maxAttempts)
		}
		if err := Execute(ctx, executable, executor); err != nil {
			return err
		}
	}
}

// NewManifest builds the running manifest for a planned run.
func NewManifest(run Run) Manifest {
	return Manifest{
		Status: StatusRunning, Scenario: run.Scenario, Profile: run.Profile,
		Policy: run.Policy, Repetition: run.Repetition, Attempt: run.Attempt,
		StartedAt:   time.Now().UTC().Format(time.RFC3339Nano),
		Fingerprint: run.Fingerprint,
	}
}

// FingerprintInputs hashes named file contents and scalar configuration in a
// stable order. Absolute paths are not hashed, so relocating an identical
// deployment does not change its experimental identity.
func FingerprintInputs(files, values map[string]string) (string, error) {
	hash := sha256.New()
	fileNames := make([]string, 0, len(files))
	for name := range files {
		fileNames = append(fileNames, name)
	}
	sort.Strings(fileNames)
	for _, name := range fileNames {
		data, err := os.ReadFile(files[name])
		if err != nil {
			return "", fmt.Errorf("experiment: fingerprint %s: %w", name, err)
		}
		_, _ = hash.Write([]byte("file\x00" + name + "\x00"))
		_, _ = hash.Write(data)
		_, _ = hash.Write([]byte{0})
	}
	valueNames := make([]string, 0, len(values))
	for name := range values {
		valueNames = append(valueNames, name)
	}
	sort.Strings(valueNames)
	for _, name := range valueNames {
		_, _ = hash.Write([]byte("value\x00" + name + "\x00" + values[name] + "\x00"))
	}
	return fmt.Sprintf("%x", hash.Sum(nil)), nil
}

func safeName(value string) bool {
	if value == "" || value == "." || value == ".." {
		return false
	}
	for _, c := range value {
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9':
		case c == '-', c == '_':
		default:
			return false
		}
	}
	return true
}
