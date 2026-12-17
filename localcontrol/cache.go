package localcontrol

import (
	"sync"
)

// Each key loads independently. Only successful reads are frozen for this run.
type entry[V any] struct {
	mu    sync.Mutex
	ready bool
	value V
}
type cache[K comparable, V any] struct{ entries sync.Map }

func (c *cache[K, V]) get(key K, load func() (V, error)) (V, error) {
	raw, ok := c.entries.Load(key)
	if !ok {
		raw, _ = c.entries.LoadOrStore(key, new(entry[V]))
	}
	e := raw.(*entry[V])
	e.mu.Lock()
	defer e.mu.Unlock()
	if !e.ready {
		value, err := load()
		if err != nil {
			return value, err
		}
		e.value = value
		e.ready = true
	}
	return e.value, nil
}

type configCache struct {
	base        cache[poolKey, *Configuration]
	adjustments cache[poolKey, *gameConfig]
	blacklist   cache[string, map[string]struct{}]
	users       cache[identity, *userSpecifiedGameConfig]
}

func (c *configCache) load(r *repository, id identity, req *RtpRequest) (*settings, error) {
	cfg, err := c.base.get(id.poolKey, func() (*Configuration, error) { return r.GetBaseConfig(&id.poolKey) })
	if err != nil {
		return nil, err
	}
	adj, err := c.adjustments.get(id.poolKey, func() (*gameConfig, error) { return r.GetGameAdjustmentConfig(&id.poolKey) })
	if err != nil {
		return nil, err
	}
	list, err := c.blacklist.get(id.Mid, func() (map[string]struct{}, error) {
		ids, err := r.CheckBlacklist(id.Mid)
		if err != nil {
			return nil, err
		}
		result := make(map[string]struct{}, len(ids))
		for _, uid := range ids {
			result[uid] = struct{}{}
		}
		return result, nil
	})
	if err != nil {
		return nil, err
	}
	user, err := c.users.get(id, func() (*userSpecifiedGameConfig, error) { return r.GetUserConfig(req) })
	if err != nil {
		return nil, err
	}
	return &settings{Configuration: cfg, GameAdjustment: adj, IsInBlackList: list, UserGameConfig: *user}, nil
}
