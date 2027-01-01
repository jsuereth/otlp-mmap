package otel

import (
	"math"
	"sync"
	"time"
	"unicode/utf8"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/jsuereth/otlp-mmap/sdk/go/mmap"
)

func safeUnixNano(t time.Time) uint64 {
	ns := t.UnixNano()
	if ns < 0 {
		return 0
	}
	return uint64(ns)
}

// attrSetCache maps OTel attribute.Distinct keys to Dictionary v2 AttributeSet refs
// so warm metric measurements resolve attr_set_ref in O(1) with zero heap allocations.
type attrSetCache struct {
	dict       *mmap.Dictionary
	maxEntries int
	mu         sync.RWMutex
	refs       map[attribute.Distinct]uint32
}

func newAttrSetCache(dict *mmap.Dictionary, maxEntries int) *attrSetCache {
	if maxEntries <= 0 {
		maxEntries = mmap.DefaultMaxAttrSetCache
	}
	return &attrSetCache{
		dict:       dict,
		maxEntries: maxEntries,
		refs:       make(map[attribute.Distinct]uint32, 128),
	}
}

// InternSet resolves or interns an attribute.Set as a Dictionary v2 Kind 5 AttributeSet.
// Returns 0 for an empty set. Warm lookups take an RLock and perform zero heap allocations.
// When the cache reaches maxEntries, returns mmap.ErrDictFull so callers fall back to inline attributes.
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
	if len(c.refs) >= c.maxEntries {
		c.mu.RUnlock()
		return 0, mmap.ErrDictFull
	}
	c.mu.RUnlock()

	attrs, err := convertAttrSet(c.dict, set)
	if err != nil {
		return 0, err
	}
	if len(attrs) == 0 {
		c.mu.Lock()
		if len(c.refs) < c.maxEntries {
			c.refs[eq] = 0
		}
		c.mu.Unlock()
		return 0, nil
	}
	ref, err := c.dict.InternAttributeSet(attrs)
	if err != nil {
		return 0, err
	}

	c.mu.Lock()
	if existing, ok := c.refs[eq]; ok {
		c.mu.Unlock()
		return existing, nil
	}
	if len(c.refs) < c.maxEntries {
		c.refs[eq] = ref
	}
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
		if kv.Key == "" {
			continue
		}
		a, err := convertKeyValue(dict, kv)
		if err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, nil
}

func convertAttrSetWithDrops(dict *mmap.Dictionary, set attribute.Set) ([]mmap.Attr, uint32) {
	n := set.Len()
	if n == 0 {
		return nil, 0
	}
	var out []mmap.Attr
	var dropped uint32
	iter := set.Iter()
	for iter.Next() {
		kv := iter.Attribute()
		if kv.Key == "" {
			continue
		}
		a, err := convertKeyValue(dict, kv)
		if err != nil {
			dropped++
			continue
		}
		if out == nil {
			out = make([]mmap.Attr, 0, n-int(dropped))
		}
		out = append(out, a)
	}
	return out, dropped
}

func convertKeyValues(dict *mmap.Dictionary, kvs []attribute.KeyValue) ([]mmap.Attr, error) {
	if len(kvs) == 0 {
		return nil, nil
	}
	out := make([]mmap.Attr, 0, len(kvs))
	for i := range kvs {
		if kvs[i].Key == "" {
			continue
		}
		a, err := convertKeyValue(dict, kvs[i])
		if err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, nil
}

func convertKeyValuesWithDrops(dict *mmap.Dictionary, kvs []attribute.KeyValue) ([]mmap.Attr, uint32) {
	if len(kvs) == 0 {
		return nil, 0
	}
	var out []mmap.Attr
	var dropped uint32
	for i := range kvs {
		if kvs[i].Key == "" {
			continue
		}
		a, err := convertKeyValue(dict, kvs[i])
		if err != nil {
			dropped++
			continue
		}
		if out == nil {
			out = make([]mmap.Attr, 0, len(kvs)-int(dropped))
		}
		out = append(out, a)
	}
	return out, dropped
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
		s := v.AsString()
		if len(s) > math.MaxUint16 {
			return mmap.AnyValue{}, mmap.ErrStringTooLong
		}
		if !utf8.ValidString(s) {
			return mmap.AnyValue{}, mmap.ErrInvalidUTF8
		}
		return mmap.StringValue(s), nil
	case attribute.BYTESLICE:
		b := v.AsByteSlice()
		if len(b) > math.MaxUint16 {
			return mmap.AnyValue{}, mmap.ErrStringTooLong
		}
		return mmap.BytesValue(b), nil
	case attribute.BOOLSLICE:
		if depth+1 > mmap.MaxTLVDepth {
			return mmap.AnyValue{}, mmap.ErrMaxDepthExceeded
		}
		bs := v.AsBoolSlice()
		if len(bs) > math.MaxUint16 {
			return mmap.AnyValue{}, mmap.ErrInvalidValueTag
		}
		items := make([]mmap.AnyValue, len(bs))
		for i, b := range bs {
			items[i] = mmap.BoolValue(b)
		}
		return mmap.ArrayValue(items), nil
	case attribute.INT64SLICE:
		if depth+1 > mmap.MaxTLVDepth {
			return mmap.AnyValue{}, mmap.ErrMaxDepthExceeded
		}
		is := v.AsInt64Slice()
		if len(is) > math.MaxUint16 {
			return mmap.AnyValue{}, mmap.ErrInvalidValueTag
		}
		items := make([]mmap.AnyValue, len(is))
		for i, n := range is {
			items[i] = mmap.IntValue(n)
		}
		return mmap.ArrayValue(items), nil
	case attribute.FLOAT64SLICE:
		if depth+1 > mmap.MaxTLVDepth {
			return mmap.AnyValue{}, mmap.ErrMaxDepthExceeded
		}
		fs := v.AsFloat64Slice()
		if len(fs) > math.MaxUint16 {
			return mmap.AnyValue{}, mmap.ErrInvalidValueTag
		}
		items := make([]mmap.AnyValue, len(fs))
		for i, f := range fs {
			items[i] = mmap.DoubleValue(f)
		}
		return mmap.ArrayValue(items), nil
	case attribute.STRINGSLICE:
		if depth+1 > mmap.MaxTLVDepth {
			return mmap.AnyValue{}, mmap.ErrMaxDepthExceeded
		}
		ss := v.AsStringSlice()
		if len(ss) > math.MaxUint16 {
			return mmap.AnyValue{}, mmap.ErrInvalidValueTag
		}
		items := make([]mmap.AnyValue, len(ss))
		for i, s := range ss {
			if len(s) > math.MaxUint16 {
				return mmap.AnyValue{}, mmap.ErrStringTooLong
			}
			if !utf8.ValidString(s) {
				return mmap.AnyValue{}, mmap.ErrInvalidUTF8
			}
			items[i] = mmap.StringValue(s)
		}
		return mmap.ArrayValue(items), nil
	case attribute.SLICE:
		if depth+1 > mmap.MaxTLVDepth {
			return mmap.AnyValue{}, mmap.ErrMaxDepthExceeded
		}
		vs := v.AsSlice()
		if len(vs) > math.MaxUint16 {
			return mmap.AnyValue{}, mmap.ErrInvalidValueTag
		}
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
		if len(kvs) > math.MaxUint16 {
			return mmap.AnyValue{}, mmap.ErrInvalidValueTag
		}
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
		s := v.Emit()
		if len(s) > math.MaxUint16 {
			return mmap.AnyValue{}, mmap.ErrStringTooLong
		}
		if !utf8.ValidString(s) {
			return mmap.AnyValue{}, mmap.ErrInvalidUTF8
		}
		return mmap.StringValue(s), nil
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
