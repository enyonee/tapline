package expr

import (
	"encoding/json"
	"fmt"
	"strings"
)

// Template is text with `${<CEL>}` insertions. A template that is exactly one insertion yields the expression's
// value as is (a number stays a number in JSON); otherwise insertions are joined as text.
type Template struct {
	parts []templatePart
}

type templatePart struct {
	text    string
	program *Program
	offset  int
}

// TemplateError is a problem of one insertion, with its 1-based position in the whole text.
type TemplateError struct {
	Position int
	Message  string
}

func (e *TemplateError) Error() string { return fmt.Sprintf("at %d: %s", e.Position, e.Message) }

// ParseTemplate compiles every insertion of the text.
func ParseTemplate(text string) (*Template, error) {
	t := &Template{}
	rest, offset := text, 0
	for {
		start := strings.Index(rest, "${")
		if start < 0 {
			if rest != "" {
				t.parts = append(t.parts, templatePart{text: rest})
			}
			return t, nil
		}
		if start > 0 {
			t.parts = append(t.parts, templatePart{text: rest[:start]})
		}
		end := closingBrace(rest[start+2:])
		if end < 0 {
			return nil, &TemplateError{Position: offset + start + 1, Message: "`${` without a closing `}`"}
		}
		src := rest[start+2 : start+2+end]
		program, err := Compile(src)
		if err != nil {
			pos := offset + start + 3
			if ce, ok := err.(*CompileError); ok {
				pos += ce.Position - 1
				return nil, &TemplateError{Position: pos, Message: ce.Message}
			}
			return nil, &TemplateError{Position: pos, Message: err.Error()}
		}
		t.parts = append(t.parts, templatePart{program: program, offset: offset + start + 2})
		consumed := start + 2 + end + 1
		rest, offset = rest[consumed:], offset+consumed
	}
}

// closingBrace finds the `}` that closes an insertion, skipping nested braces and quoted strings.
func closingBrace(s string) int {
	depth := 0
	var quote byte
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case quote != 0:
			if c == '\\' {
				i++
			} else if c == quote {
				quote = 0
			}
		case c == '\'' || c == '"':
			quote = c
		case c == '{':
			depth++
		case c == '}':
			if depth == 0 {
				return i
			}
			depth--
		}
	}
	return -1
}

// Programs lists the compiled insertions.
func (t *Template) Programs() []*Program {
	var out []*Program
	for _, p := range t.parts {
		if p.program != nil {
			out = append(out, p.program)
		}
	}
	return out
}

// Dynamic reports whether the text has any insertion.
func (t *Template) Dynamic() bool { return len(t.Programs()) > 0 }

// Value renders the template; a single insertion keeps its type.
func (t *Template) Value(v Vars) (any, error) {
	if len(t.parts) == 1 && t.parts[0].program != nil {
		return t.parts[0].program.Eval(v)
	}
	return t.String(v)
}

// String renders the template as text.
func (t *Template) String(v Vars) (string, error) {
	var b strings.Builder
	for _, p := range t.parts {
		if p.program == nil {
			b.WriteString(p.text)
			continue
		}
		out, err := p.program.Eval(v)
		if err != nil {
			return "", err
		}
		b.WriteString(textOf(out))
	}
	return b.String(), nil
}

func textOf(v any) string {
	switch val := v.(type) {
	case nil:
		return ""
	case string:
		return val
	case map[string]any, []any:
		raw, _ := json.Marshal(val)
		return string(raw)
	}
	return fmt.Sprint(v)
}

// JSONTemplate is a JSON value whose strings are templates.
type JSONTemplate struct {
	value any
}

// TemplateIssue names the JSON path of a bad template string.
type TemplateIssue struct {
	Path string
	Err  error
}

// ParseJSONTemplate compiles every string of the value; issues carry the path below the value.
func ParseJSONTemplate(value any) (*JSONTemplate, []TemplateIssue) {
	var issues []TemplateIssue
	compiled := compileJSON(value, "", &issues)
	return &JSONTemplate{value: compiled}, issues
}

func compileJSON(value any, path string, issues *[]TemplateIssue) any {
	switch val := value.(type) {
	case string:
		t, err := ParseTemplate(val)
		if err != nil {
			*issues = append(*issues, TemplateIssue{Path: path, Err: err})
			return val
		}
		return t
	case map[string]any:
		out := make(map[string]any, len(val))
		for k, item := range val {
			out[k] = compileJSON(item, path+"."+k, issues)
		}
		return out
	case []any:
		out := make([]any, len(val))
		for i, item := range val {
			out[i] = compileJSON(item, fmt.Sprintf("%s[%d]", path, i), issues)
		}
		return out
	}
	return value
}

// Programs lists every compiled insertion of the value.
func (j *JSONTemplate) Programs() []*Program {
	var out []*Program
	walkTemplates(j.value, func(t *Template) { out = append(out, t.Programs()...) })
	return out
}

func walkTemplates(value any, visit func(*Template)) {
	switch val := value.(type) {
	case *Template:
		visit(val)
	case map[string]any:
		for _, item := range val {
			walkTemplates(item, visit)
		}
	case []any:
		for _, item := range val {
			walkTemplates(item, visit)
		}
	}
}

// Render evaluates the value.
func (j *JSONTemplate) Render(v Vars) (any, error) { return renderJSON(j.value, v) }

func renderJSON(value any, v Vars) (any, error) {
	switch val := value.(type) {
	case *Template:
		return val.Value(v)
	case map[string]any:
		out := make(map[string]any, len(val))
		for k, item := range val {
			rendered, err := renderJSON(item, v)
			if err != nil {
				return nil, err
			}
			out[k] = rendered
		}
		return out, nil
	case []any:
		out := make([]any, len(val))
		for i, item := range val {
			rendered, err := renderJSON(item, v)
			if err != nil {
				return nil, err
			}
			out[i] = rendered
		}
		return out, nil
	}
	return value, nil
}
