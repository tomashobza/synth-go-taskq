package examples

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"

	"github.com/synthetics/go-taskq/pkg/worker"
)

// Limits keep a single CPU job from monopolising a worker slot for minutes.
const (
	MaxPrimeLimit     = 50_000_000
	MaxHashChainRound = 20_000_000
	checkEvery        = 1 << 16
)

// PrimesPayload asks for the primes up to Limit.
type PrimesPayload struct {
	Limit int `json:"limit"`
}

// PrimesResult is stored as the job result.
type PrimesResult struct {
	Count   int `json:"count"`
	Largest int `json:"largest"`
}

// Primes counts primes <= limit with a sieve of Eratosthenes.
func Primes(ctx context.Context, job *worker.Job) error {
	var p PrimesPayload
	if err := job.Decode(&p); err != nil {
		return err
	}
	if p.Limit < 2 || p.Limit > MaxPrimeLimit {
		return worker.Permanent(fmt.Errorf("limit must be between 2 and %d, got %d", MaxPrimeLimit, p.Limit))
	}
	res, err := countPrimes(ctx, p.Limit)
	if err != nil {
		return err
	}
	return job.SetResult(res)
}

func countPrimes(ctx context.Context, limit int) (PrimesResult, error) {
	composite := make([]bool, limit+1)
	var res PrimesResult
	for i := 2; i <= limit; i++ {
		if i%checkEvery == 0 && ctx.Err() != nil {
			return res, context.Cause(ctx)
		}
		if composite[i] {
			continue
		}
		res.Count++
		res.Largest = i
		for j := i * i; j <= limit && j > 0; j += i {
			composite[j] = true
		}
	}
	return res, nil
}

// HashChainPayload asks for Rounds iterations of SHA-256 starting at Seed.
type HashChainPayload struct {
	Seed   string `json:"seed"`
	Rounds int    `json:"rounds"`
}

// HashChain computes sha256^rounds(seed), a stand-in for proof-of-work or
// key-stretching style CPU work.
func HashChain(ctx context.Context, job *worker.Job) error {
	var p HashChainPayload
	if err := job.Decode(&p); err != nil {
		return err
	}
	if p.Rounds < 1 || p.Rounds > MaxHashChainRound {
		return worker.Permanent(fmt.Errorf("rounds must be between 1 and %d, got %d", MaxHashChainRound, p.Rounds))
	}
	if p.Seed == "" {
		return worker.Permanent(errors.New("seed is required"))
	}
	digest, err := hashChain(ctx, []byte(p.Seed), p.Rounds)
	if err != nil {
		return err
	}
	return job.SetResult(map[string]any{"digest": digest, "rounds": p.Rounds})
}

func hashChain(ctx context.Context, seed []byte, rounds int) (string, error) {
	sum := sha256.Sum256(seed)
	for i := 1; i < rounds; i++ {
		if i%checkEvery == 0 && ctx.Err() != nil {
			return "", context.Cause(ctx)
		}
		sum = sha256.Sum256(sum[:])
	}
	return hex.EncodeToString(sum[:]), nil
}
