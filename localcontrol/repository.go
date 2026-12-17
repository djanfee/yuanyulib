package localcontrol

import (
	"encoding/json"
	"fmt"
)

// The host owns database connections and logging. Only cache misses call these procedures.
type repository struct{ db Procedures }

func (r *repository) query(id int, args ...any) (map[string]any, error) {
	data, _, code, err := r.db.CallProcedure(id, args...)
	if err != nil {
		return nil, fmt.Errorf("control procedure %d: %w", id, err)
	}
	if id == 3 && code == 2 {
		return map[string]any{}, nil
	}
	if code != 1 {
		return nil, fmt.Errorf("control procedure %d returned code %d", id, code)
	}
	return data, nil
}

func decode[T any](v any) (*T, error) {
	if v == nil {
		return nil, fmt.Errorf("missing control configuration %T", new(T))
	}
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	var cfg T
	if err = json.Unmarshal(raw, &cfg); err != nil {
		return nil, err
	}
	return &cfg, nil
}
func (r *repository) GetBaseConfig(k *poolKey) (*Configuration, error) {
	data, err := r.query(1, k.Mid, k.Currency, int(k.Gid))
	if err != nil {
		return nil, err
	}
	return decode[Configuration](data["out_basic_info"])
}
func (r *repository) GetGameAdjustmentConfig(k *poolKey) (*gameConfig, error) {
	data, err := r.query(2, k.Mid, k.Currency, int(k.Gid))
	if err != nil {
		return nil, err
	}
	rows, _ := data["out_data"].([]any)
	if len(rows) == 0 {
		return nil, fmt.Errorf("missing control adjustment configuration")
	}
	return decode[gameConfig](rows[0])
}
func (r *repository) GetUserConfig(q *RtpRequest) (*userSpecifiedGameConfig, error) {
	data, err := r.query(3, q.Mid, q.Uid, q.Currency, int(q.Gid))
	if err != nil {
		return nil, err
	}
	return decode[userSpecifiedGameConfig](data)
}
func (r *repository) CheckBlacklist(mid string) ([]string, error) {
	data, err := r.query(29, mid)
	if err != nil {
		return nil, err
	}
	rows, ok := data["out_data"]
	if !ok {
		return nil, fmt.Errorf("missing control list")
	}
	if rows == nil {
		return nil, nil
	}
	list, err := decode[[]controlList](rows)
	if err != nil {
		return nil, err
	}
	ids := make([]string, 0, len(*list))
	for _, user := range *list {
		ids = append(ids, user.UserID)
	}
	return ids, nil
}
