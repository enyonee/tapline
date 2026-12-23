package desc

import (
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/enyonee/tapline/internal/expr"
)

// Issue is one problem of a description (`ConnectionDescriptionIssue`).
type Issue struct {
	Field    string `json:"field"`
	Code     string `json:"code"`
	Expected string `json:"expected"`
	Example  string `json:"example,omitempty"`
	Position int    `json:"position,omitempty"`
}

// reader walks the raw JSON and collects issues with their paths.
type reader struct {
	issues  []Issue
	secrets map[string]bool
}

func (r *reader) add(field, code, expected, example string) {
	r.issues = append(r.issues, Issue{Field: field, Code: code, Expected: expected, Example: example})
}

// object checks that v is an object with only the allowed keys.
func (r *reader) object(path string, v any, allowed ...string) map[string]any {
	m, ok := v.(map[string]any)
	if !ok {
		r.add(path, "not_object", "an object", "")
		return nil
	}
	var unknown []string
	for key := range m {
		if !contains(allowed, key) {
			unknown = append(unknown, key)
		}
	}
	sort.Strings(unknown)
	for _, key := range unknown {
		r.add(path+"."+key, "unknown_field", "one of: "+strings.Join(allowed, ", "), "")
	}
	return m
}

func (r *reader) required(path string, m map[string]any, key string) (any, bool) {
	v, ok := m[key]
	if !ok || v == nil {
		r.add(path+"."+key, "field_required", "a value", "")
		return nil, false
	}
	return v, true
}

func (r *reader) text(path string, m map[string]any, key string, required bool) (string, bool) {
	v, ok := m[key]
	if !ok || v == nil {
		if required {
			r.add(path+"."+key, "field_required", "a string", "")
		}
		return "", false
	}
	s, isText := v.(string)
	if !isText || (required && strings.TrimSpace(s) == "") {
		r.add(path+"."+key, "not_text", "a non-empty string", "")
		return "", false
	}
	return s, true
}

func (r *reader) oneOf(path string, m map[string]any, key string, values ...string) string {
	s, ok := r.text(path, m, key, true)
	if !ok {
		return ""
	}
	if !contains(values, s) {
		r.add(path+"."+key, "value_not_allowed", "one of: "+strings.Join(values, ", "), values[0])
		return ""
	}
	return s
}

// integer reads an optional integer in [min, max]; a value under min is `interval_too_small` when interval is set.
func (r *reader) integer(path string, m map[string]any, key string, bounds [2]int64, interval bool) (int64, bool) {
	v, ok := m[key]
	if !ok || v == nil {
		return 0, false
	}
	n, isInt := expr.AsInt(v)
	if !isInt {
		r.add(path+"."+key, "not_integer", fmt.Sprintf("an integer from %d to %d", bounds[0], bounds[1]), fmt.Sprint(bounds[0]))
		return 0, false
	}
	if n < bounds[0] && interval {
		r.add(path+"."+key, "interval_too_small", fmt.Sprintf("at least %d", bounds[0]), fmt.Sprint(bounds[0]))
		return 0, false
	}
	if n < bounds[0] || n > bounds[1] {
		r.add(path+"."+key, "out_of_range", fmt.Sprintf("an integer from %d to %d", bounds[0], bounds[1]), fmt.Sprint(bounds[0]))
		return 0, false
	}
	return n, true
}

// cel compiles one expression; secretAllowed is false where a secret must never flow (emit, filter).
func (r *reader) cel(path string, v any, secretAllowed bool) *expr.Program {
	src, ok := v.(string)
	if !ok {
		r.add(path, "not_text", "a CEL expression as a string", "msg.op == 10")
		return nil
	}
	program, err := expr.Compile(src)
	if err != nil {
		var ce *expr.CompileError
		position := 1
		if errors.As(err, &ce) {
			position = ce.Position
		}
		r.issues = append(r.issues, Issue{Field: path, Code: "cel_compile_error", Expected: "a valid CEL expression: " + messageOf(err), Position: position})
		return nil
	}
	r.checkSecrets(path, program, secretAllowed)
	return program
}

func (r *reader) checkSecrets(path string, program *expr.Program, secretAllowed bool) {
	if !secretAllowed && expr.ReadsSecretAtAll(program.Source()) {
		r.add(path, "secret_not_allowed", "an expression without secret.*: a secret never reaches events, filters or statuses", "")
		return
	}
	for _, name := range program.Secrets() {
		if !r.secrets[name] {
			r.add(path, "unknown_reference", "a secret declared in secrets: "+r.secretList(), "secret."+r.firstSecret())
		}
	}
}

func (r *reader) secretList() string {
	if len(r.secrets) == 0 {
		return "(none declared)"
	}
	names := make([]string, 0, len(r.secrets))
	for name := range r.secrets {
		names = append(names, name)
	}
	sort.Strings(names)
	return strings.Join(names, ", ")
}

func (r *reader) firstSecret() string {
	names := strings.Split(r.secretList(), ", ")
	if names[0] == "(none declared)" {
		return "token"
	}
	return names[0]
}

// template compiles text with `${}` insertions.
func (r *reader) template(path string, v any, secretAllowed bool) *expr.Template {
	s, ok := v.(string)
	if !ok {
		r.add(path, "not_text", "a string, insertions as ${<CEL>}", "Bearer ${secret.token}")
		return nil
	}
	t, err := expr.ParseTemplate(s)
	if err != nil {
		var te *expr.TemplateError
		position := 1
		if errors.As(err, &te) {
			position = te.Position
		}
		r.issues = append(r.issues, Issue{Field: path, Code: "cel_compile_error", Expected: "a valid ${<CEL>} insertion: " + messageOf(err), Position: position})
		return nil
	}
	for _, program := range t.Programs() {
		r.checkSecrets(path, program, secretAllowed)
	}
	return t
}

func (r *reader) jsonTemplate(path string, v any) *expr.JSONTemplate {
	t, issues := expr.ParseJSONTemplate(v)
	for _, issue := range issues {
		var te *expr.TemplateError
		position := 1
		if errors.As(issue.Err, &te) {
			position = te.Position
		}
		r.issues = append(r.issues, Issue{Field: path + issue.Path, Code: "cel_compile_error", Expected: "a valid ${<CEL>} insertion: " + messageOf(issue.Err), Position: position})
	}
	for _, program := range t.Programs() {
		r.checkSecrets(path, program, true)
	}
	return t
}

func (r *reader) headers(path string, v any) map[string]*expr.Template {
	m, ok := v.(map[string]any)
	if !ok {
		r.add(path, "not_object", "an object of header name to text", `{"Authorization": "Bearer ${secret.token}"}`)
		return nil
	}
	out := map[string]*expr.Template{}
	for name, value := range m {
		if !headerName(name) {
			r.add(path+"."+name, "not_header_name", "an HTTP header name", "Authorization")
			continue
		}
		out[name] = r.template(path+"."+name, value, true)
	}
	return out
}

func (r *reader) assigns(path string, v any, reserved bool) []Assign {
	m, ok := v.(map[string]any)
	if !ok {
		r.add(path, "not_object", "an object of state name to CEL", `{"seq": "msg.s"}`)
		return nil
	}
	names := make([]string, 0, len(m))
	for name := range m {
		names = append(names, name)
	}
	sort.Strings(names)
	var out []Assign
	for _, name := range names {
		if reserved && strings.HasPrefix(name, "$") {
			r.add(path+"."+name, "value_not_allowed", "a state name without the leading $ (reserved for the listener)", "cursor")
			continue
		}
		if program := r.cel(path+"."+name, m[name], false); program != nil {
			out = append(out, Assign{Name: name, Expr: program})
		}
	}
	return out
}

func messageOf(err error) string {
	var ce *expr.CompileError
	if errors.As(err, &ce) {
		return ce.Message
	}
	var te *expr.TemplateError
	if errors.As(err, &te) {
		return te.Message
	}
	return err.Error()
}

func headerName(name string) bool {
	if name == "" {
		return false
	}
	for _, c := range name {
		if c <= ' ' || c >= 127 || strings.ContainsRune("()<>@,;:\\\"/[]?={}", c) {
			return false
		}
	}
	return true
}

func contains(list []string, s string) bool {
	for _, item := range list {
		if item == s {
			return true
		}
	}
	return false
}
