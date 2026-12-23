package expr

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"time"

	"cel.dev/cel-go/common/types"
	"cel.dev/cel-go/common/types/ref"
	"cel.dev/cel-go/common/types/traits"
)

func toJSON(v ref.Val) (any, error) {
	switch val := v.(type) {
	case types.Null:
		return nil, nil
	case types.Bool:
		return bool(val), nil
	case types.Int:
		return int64(val), nil
	case types.Uint:
		return uint64(val), nil
	case types.Double:
		return float64(val), nil
	case types.String:
		return string(val), nil
	case types.Bytes:
		return string(val), nil
	case types.Timestamp:
		return val.Time.UTC().Format(time.RFC3339Nano), nil
	case types.Duration:
		return val.Duration.String(), nil
	}
	if lister, ok := v.(traits.Lister); ok {
		return listToJSON(lister)
	}
	if mapper, ok := v.(traits.Mapper); ok {
		return mapToJSON(mapper)
	}
	if v.Type() == types.OptionalType {
		opt := v.(*types.Optional)
		if !opt.HasValue() {
			return nil, nil
		}
		return toJSON(opt.GetValue())
	}
	native := v.Value()
	if _, err := json.Marshal(native); err != nil {
		return nil, fmt.Errorf("%w: value of type %s is not JSON", ErrRuntime, v.Type().TypeName())
	}
	return native, nil
}

func listToJSON(lister traits.Lister) (any, error) {
	out := []any{}
	it := lister.Iterator()
	for it.HasNext() == types.True {
		item, err := toJSON(it.Next())
		if err != nil {
			return nil, err
		}
		out = append(out, item)
	}
	return out, nil
}

func mapToJSON(mapper traits.Mapper) (any, error) {
	out := map[string]any{}
	it := mapper.Iterator()
	for it.HasNext() == types.True {
		key := it.Next()
		value, found := mapper.Find(key)
		if !found {
			continue
		}
		item, err := toJSON(value)
		if err != nil {
			return nil, err
		}
		out[fmt.Sprint(key.Value())] = item
	}
	return out, nil
}

// Normalize turns json.Number into int64 when integral and float64 otherwise, recursively, so CEL compares
// `msg.op == 10` as integers.
func Normalize(v any) any {
	switch val := v.(type) {
	case json.Number:
		if i, err := val.Int64(); err == nil {
			return i
		}
		f, _ := val.Float64()
		return f
	case float64:
		if val == math.Trunc(val) && math.Abs(val) < 1<<53 {
			return int64(val)
		}
		return val
	case map[string]any:
		for k, item := range val {
			val[k] = Normalize(item)
		}
		return val
	case []any:
		for i, item := range val {
			val[i] = Normalize(item)
		}
		return val
	}
	return v
}

// DecodeJSON parses a message as JSON with integers kept integral.
func DecodeJSON(raw []byte) (any, error) {
	var v any
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	return Normalize(v), nil
}

// AsInt converts an evaluated number to an integer.
func AsInt(v any) (int64, bool) {
	switch n := v.(type) {
	case int64:
		return n, true
	case uint64:
		return int64(n), n <= math.MaxInt64
	case float64:
		return int64(n), n == math.Trunc(n)
	case int:
		return int64(n), true
	}
	return 0, false
}
