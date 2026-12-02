package zerolog

import "context"

// errValue is the normalized result of serializing an error.
//
// ok reports whether the error produced a value. Destinations decide how an
// absent value is rendered: object fields are omitted, while array elements
// and key/value lists use a null placeholder.
type errValue struct {
	ok    bool
	value interface{}
}

func marshalErr(err error) errValue {
	return marshalErrUsing(ErrorMarshalFunc, err)
}

func marshalErrUsing(marshal func(error) interface{}, err error) errValue {
	switch m := marshal(err).(type) {
	case nil:
		return errValue{}
	case LogObjectMarshaler:
		return errValue{ok: true, value: m}
	case error:
		if isNilValue(m) {
			return errValue{}
		}
		return errValue{ok: true, value: m.Error()}
	case string:
		return errValue{ok: true, value: m}
	default:
		return errValue{ok: true, value: m}
	}
}

func (v errValue) appendValue(dst []byte, stack bool, ctx context.Context, hooks []Hook) []byte {
	if obj, ok := v.value.(LogObjectMarshaler); ok {
		return appendObject(dst, obj, stack, ctx, hooks)
	}
	if s, ok := v.value.(string); ok {
		return enc.AppendString(dst, s)
	}
	return enc.AppendInterface(dst, v.value)
}

func (v errValue) appendField(dst []byte, key string, stack bool, ctx context.Context, hooks []Hook) []byte {
	if !v.ok {
		return dst
	}
	dst = enc.AppendKey(dst, key)
	return v.appendValue(dst, stack, ctx, hooks)
}

func (v errValue) appendOrNil(dst []byte, stack bool, ctx context.Context, hooks []Hook) []byte {
	if !v.ok {
		return enc.AppendNil(dst)
	}
	return v.appendValue(dst, stack, ctx, hooks)
}

func (v errValue) appendArrayElement(dst []byte, stack bool, ctx context.Context, hooks []Hook) []byte {
	dst = enc.AppendArrayDelim(dst)
	return v.appendOrNil(dst, stack, ctx, hooks)
}
