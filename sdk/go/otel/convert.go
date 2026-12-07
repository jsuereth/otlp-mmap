package otel

import (
	"sync"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/jsuereth/otlp-mmap/sdk/go/mmap"
)

// attrSetCache maps OTel attribute.Distinct keys to Dictionary v2 AttributeSet refs
// so warm metric measurements resolve attr_set_ref in O(1) with zero heap allocations.
type attrSetCache struct {
	dict *mmap.Dictionary
	mu   sync.RWMutex
	refs map[attribute.Distinct]uint32
}

func newAttrSetCache(dict *mmap.Dictionary) *attrSetCache {
	return &attrSetCache{
		dict: dict,
		refs: make(map[attribute.Distinct]uint32, 128),
	}
}

// InternSet resolves or interns an attribute.Set as a Dictionary v2 Kind 5 AttributeSet.
// Returns 0 for an empty set. Warm lookups take an RLock and perform zero heap allocations.
func (c *attrSetCache) InternSet(set attribute.Set) (uint32, error) {
	if set.Len() == 0 {
		return 0, nil
	}
	eq := set.Equivalent()
	c.mu.RLock()
	if ref, ok := c.refs[eq]; ok {
		c.mu.RUnlock()
		return ref, nil
	}
	c.mu.RUnlock()

	attrs, err := convertAttrSet(c.dict, set)
	if err != nil {
		return 0, err
	}
	ref, err := c.dict.InternAttributeSet(attrs)
	if err != nil {
		return 0, err
	}

	c.mu.Lock()
	c.refs[eq] = ref
	c.mu.Unlock()
	return ref, nil
}

func convertAttrSet(dict *mmap.Dictionary, set attribute.Set) ([]mmap.Attr, error) {
	n := set.Len()
	if n == 0 {
		return nil, nil
	}
	out := make([]mmap.Attr, 0, n)
	iter := set.Iter()
	for iter.Next() {
		kv := iter.Attribute()
		a, err := convertKeyValue(dict, kv)
		if err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, nil
}

func convertKeyValues(dict *mmap.Dictionary, kvs []attribute.KeyValue) ([]mmap.Attr, error) {
	if len(kvs) == 0 {
		return nil, nil
	}
	out := make([]mmap.Attr, 0, len(kvs))
	for i := range kvs {
		a, err := convertKeyValue(dict, kvs[i])
		if err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, nil
}

func convertKeyValue(dict *mmap.Dictionary, kv attribute.KeyValue) (mmap.Attr, error) {
	keyRef, err := dict.InternString(string(kv.Key))
	if err != nil {
		return mmap.Attr{}, err
	}
	val, err := convertValue(dict, kv.Value, 0)
	if err != nil {
		return mmap.Attr{}, err
	}
	return mmap.Attr{KeyRef: uint64(keyRef), Value: val}, nil
}

func convertValue(dict *mmap.Dictionary, v attribute.Value, depth int) (mmap.AnyValue, error) {
	if depth > mmap.MaxTLVDepth {
		return mmap.AnyValue{}, mmap.ErrMaxDepthExceeded
	}
	switch v.Type() {
	case attribute.EMPTY:
		return mmap.EmptyValue(), nil
	case attribute.BOOL:
		return mmap.BoolValue(v.AsBool()), nil
	case attribute.INT64:
		return mmap.IntValue(v.AsInt64()), nil
	case attribute.FLOAT64:
		return mmap.DoubleValue(v.AsFloat64()), nil
	case attribute.STRING:
		return mmap.StringValue(v.AsString()), nil
	case attribute.BYTESLICE:
		return mmap.BytesValue(v.AsByteSlice()), nil
	case attribute.BOOLSLICE:
		bs := v.AsBoolSlice()
		items := make([]mmap.AnyValue, len(bs))
		for i, b := range bs {
			items[i] = mmap.BoolValue(b)
		}
		return mmap.ArrayValue(items), nil
	case attribute.INT64SLICE:
		is := v.AsInt64Slice()
		items := make([]mmap.AnyValue, len(is))
		for i, n := range is {
			items[i] = mmap.IntValue(n)
		}
		return mmap.ArrayValue(items), nil
	case attribute.FLOAT64SLICE:
		fs := v.AsFloat64Slice()
		items := make([]mmap.AnyValue, len(fs))
		for i, f := range fs {
			items[i] = mmap.DoubleValue(f)
		}
		return mmap.ArrayValue(items), nil
	case attribute.STRINGSLICE:
		ss := v.AsStringSlice()
		items := make([]mmap.AnyValue, len(ss))
		for i, s := range ss {
			items[i] = mmap.StringValue(s)
		}
		return mmap.ArrayValue(items), nil
	case attribute.SLICE:
		if depth+1 > mmap.MaxTLVDepth {
			return mmap.AnyValue{}, mmap.ErrMaxDepthExceeded
		}
		vs := v.AsSlice()
		items := make([]mmap.AnyValue, len(vs))
		var err error
		for i := range vs {
			items[i], err = convertValue(dict, vs[i], depth+1)
			if err != nil {
				return mmap.AnyValue{}, err
			}
		}
		return mmap.ArrayValue(items), nil
	case attribute.MAP:
		if depth+1 > mmap.MaxTLVDepth {
			return mmap.AnyValue{}, mmap.ErrMaxDepthExceeded
		}
		kvs := v.AsMap()
		attrs := make([]mmap.Attr, len(kvs))
		for i := range kvs {
			keyRef, err := dict.InternString(string(kvs[i].Key))
			if err != nil {
				return mmap.AnyValue{}, err
			}
			mv, err := convertValue(dict, kvs[i].Value, depth+1)
			if err != nil {
				return mmap.AnyValue{}, err
			}
			attrs[i] = mmap.Attr{KeyRef: uint64(keyRef), Value: mv}
		}
		return mmap.KVListValue(attrs), nil
	default:
		return mmap.StringValue(v.Emit()), nil
	}
}

func spanContextToWire(sc trace.SpanContext) mmap.SpanContext {
	var out mmap.SpanContext
	tid := sc.TraceID()
	sid := sc.SpanID()
	copy(out.TraceID[:], tid[:])
	copy(out.SpanID[:], sid[:])
	flags := uint32(sc.TraceFlags())
	// Preserve OTLP SpanFlags bit 8 (HAS_IS_REMOTE) and bit 9 (IS_REMOTE).
	flags |= 0x100
	if sc.IsRemote() {
		flags |= 0x200
	}
	out.Flags = flags
	return out
}
