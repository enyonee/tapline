package expr

import (
	"fmt"
	"regexp"
	"sort"
	"strings"
)

// Functions is the short list of what an expression can call, shown with a compile error about an unknown name.
const Functions = "available: has(x.f), size, in, matches, startsWith, endsWith, contains, int, uint, double, string, " +
	"bool, bytes, timestamp, duration, dyn, type; macros all, exists, exists_one, map, filter; strings charAt, indexOf, " +
	"lastIndexOf, lowerAscii, upperAscii, replace, split, substring, trim, join, reverse, strings.quote, \"%s\".format; " +
	"math.abs, math.ceil, math.floor, math.round, math.trunc, math.sign, math.greatest, math.least, math.sqrt, " +
	"math.isNaN, math.isInf; lists flatten, slice, distinct, sort, sortBy, lists.range; sets.contains, " +
	"sets.intersects, sets.equivalent; base64.encode, base64.decode; optional ?.f, ?[k], orValue, hasValue"

var unknownName = regexp.MustCompile(`(?:undeclared reference to|found no matching overload for) '([^']+)'`)

// mathNames are the math extension functions, so a bare `abs(x)` is pointed to `math.abs(x)`.
var mathNames = map[string]bool{
	"abs": true, "ceil": true, "floor": true, "round": true, "trunc": true, "sign": true, "greatest": true,
	"least": true, "sqrt": true, "isNaN": true, "isInf": true,
}

// hinted adds to a compile message about an unknown function what to call instead and what is available.
func hinted(message string) string {
	m := unknownName.FindStringSubmatch(message)
	if m == nil {
		return message
	}
	name := m[1]
	if i := strings.LastIndex(name, "."); i >= 0 {
		name = name[i+1:]
	}
	if mathNames[name] {
		message += "; use math." + name + "(x)"
	}
	return message + "; " + Functions
}

const keyListLimit = 20

var noSuchKey = regexp.MustCompile(`no such key: (\S+)`)

// missingKeyHint explains a "no such key" failure: the top-level keys of msg and resp as the expression saw them, and
// where the payload lives (SSE: msg.data; JSON poll: resp, the answer root, with items choosing the list).
func missingKeyHint(message, src string, v Vars) string {
	if !noSuchKey.MatchString(message) {
		return ""
	}
	var parts []string
	for _, o := range []struct {
		name  string
		value any
	}{{"msg", v.Msg}, {"resp", v.Resp}} {
		// A poll rule has no msg: when the expression reaches for msg there, show resp instead.
		if o.value == nil || !(mentions(src, o.name) || (o.name == "resp" && v.Msg == nil && mentions(src, "msg"))) {
			continue
		}
		parts = append(parts, o.name+" keys: "+keysOf(o.value))
	}
	parts = append(parts, "shape: SSE message payload is msg.data (JSON fields msg.data.<field>); JSON poll answer root is resp (items = list inside it, e.g. resp.result)")
	return "; " + strings.Join(parts, "; ")
}

func mentions(src, name string) bool {
	return regexp.MustCompile(`(^|[^A-Za-z0-9_.])` + name + `([^A-Za-z0-9_]|$)`).MatchString(src)
}

func keysOf(value any) string {
	m, ok := value.(map[string]any)
	if !ok {
		if value == nil {
			return "(null)"
		}
		return fmt.Sprintf("(not an object: %T)", value)
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	more := len(keys) - keyListLimit
	if more > 0 {
		keys = keys[:keyListLimit]
	}
	for i, k := range keys {
		if len(k) > 40 {
			keys[i] = k[:40] + "..."
		}
	}
	out := "[" + strings.Join(keys, ", ") + "]"
	if more > 0 {
		out += fmt.Sprintf(" and %d more", more)
	}
	return out
}
