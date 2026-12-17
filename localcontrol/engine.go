// Package localcontrol runs RTP calculation and settlement in memory.
// Share an engine across players and serialize rounds for each player.
package localcontrol

import (
	"errors"
	"math"
	"strings"
	"sync"
	"sync/atomic"
)

type Procedures interface {
	CallProcedure(requestID int, inputs ...any) (map[string]any, string, int, error)
}

type Engine struct {
	repo    repository
	window  int
	current atomic.Pointer[ledger]
}

// New creates an isolated engine. A zero window retains the last 100000 rounds.
func New(db Procedures, window int) (*Engine, error) {
	if db == nil || window < 0 || window > 10000000 {
		return nil, errors.New("invalid control database or dedup window")
	}
	if window == 0 {
		window = 100000
	}
	e := &Engine{repo: repository{db}, window: window}
	e.Reset()
	return e, nil
}

// Reset clears all pools, histories, configuration and duplicate records.
// Stop all rounds before calling Reset.
func (e *Engine) Reset() {
	e.current.Store(&ledger{pools: make(map[poolKey]*conf), rounds: make(map[roundKey]amounts), order: make([]roundKey, 0, e.window)})
}

var ErrConflict = errors.New("control round already settled with different amounts")

// Settlement amounts are in currency units. BetQuantity in RtpRequest uses 1/10000 units.
type Settlement struct {
	Gid                         int64
	Mid, Uid, Currency, RoundID string
	Income, Chip, DeltaD        float64
}
type Result struct {
	D         float64
	Duplicate bool
}

func finite(v float64) bool { return !math.IsNaN(v) && !math.IsInf(v, 0) }

type poolKey struct {
	Gid           int64
	Mid, Currency string
}
type identity struct {
	poolKey
	Uid string
}

func (id identity) valid() bool {
	return id.Gid > 0 && strings.TrimSpace(id.Mid) != "" && strings.TrimSpace(id.Currency) != "" && strings.TrimSpace(id.Uid) != ""
}

type roundKey struct {
	identity
	RoundID string
}
type amounts struct{ income, chip, delta float64 }
type ledger struct {
	sync.RWMutex
	pools    map[poolKey]*conf
	rounds   map[roundKey]amounts
	order    []roundKey
	next     int
	settings configCache
}

func (l *ledger) snapshot(id identity) *conf {
	l.RLock()
	defer l.RUnlock()
	c := &conf{HistoryData: &map[string]playerTotalData{}}
	if pool := l.pools[id.poolKey]; pool != nil {
		c.D = pool.D
		if h, ok := (*pool.HistoryData)[id.Uid]; ok {
			(*c.HistoryData)[id.Uid] = h
		}
	}
	return c
}

func (e *Engine) Settle(s Settlement) (Result, error) {
	id := identity{poolKey{s.Gid, s.Mid, s.Currency}, s.Uid}
	if !id.valid() || strings.TrimSpace(s.RoundID) == "" || s.Chip <= 0 || !finite(s.Chip) || !finite(s.Income) || !finite(s.DeltaD) {
		return Result{}, errors.New("invalid control settlement")
	}
	l := e.current.Load()
	l.Lock()
	defer l.Unlock()
	key := roundKey{id, s.RoundID}
	a := amounts{s.Income, s.Chip, s.DeltaD}
	pool := l.pools[id.poolKey]
	if old, ok := l.rounds[key]; ok {
		if old != a {
			return Result{}, ErrConflict
		}
		return Result{D: pool.D.InexactFloat64(), Duplicate: true}, nil
	}
	if pool == nil {
		pool = &conf{HistoryData: &map[string]playerTotalData{}}
		l.pools[id.poolKey] = pool
	}
	d := newControlService(pool).SetHistoryData(s.Uid, a.income, a.chip, a.delta)
	// FIFO window. Retries do not consume more slots.
	if len(l.order) == cap(l.order) {
		delete(l.rounds, l.order[l.next])
		l.order[l.next] = key
		l.next = (l.next + 1) % len(l.order)
	} else {
		l.order = append(l.order, key)
	}
	l.rounds[key] = a
	return Result{D: d}, nil
}

func (e *Engine) Calculate(req RtpRequest) (*RtpResponse, error) {
	id := identity{poolKey{req.Gid, req.Mid, req.Currency}, req.Uid}
	if !id.valid() || req.BetQuantity <= 0 {
		return nil, errors.New("invalid control request")
	}
	l := e.current.Load()
	settings, err := l.settings.load(&e.repo, id, &req)
	if err != nil {
		return nil, err
	}
	snap := l.snapshot(id)
	snap.BaseLogic = settings
	return newControlService(snap).Calculate(&req)
}
