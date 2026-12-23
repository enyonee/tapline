// Package expr compiles and evaluates the CEL expressions and `${<CEL>}` templates of a listener description.
//
// Every expression sees the same variables: `msg` (the incoming message as JSON), `state` (persisted values),
// `secret` (the connection's secrets by name), `resp` (the bootstrap or poll answer), `items` (the polled items) and
// `now`. Evaluation is bounded by a cost limit, so an expression cannot loop or grow without end.
package expr

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"cel.dev/cel-go/cel"
	"cel.dev/cel-go/common/ast"
	"cel.dev/cel-go/ext"
)

// CostLimit bounds one evaluation; a Discord or Slack rule costs well under a hundred.
const CostLimit = 100_000

// Vars are the values an expression is evaluated with; a nil field is bound to null.
type Vars struct {
	Msg    any
	State  map[string]any
	Secret map[string]string
	Resp   any
	Items  []any
	Now    time.Time
}

func (v Vars) activation() map[string]any {
	state := v.State
	if state == nil {
		state = map[string]any{}
	}
	secret := v.Secret
	if secret == nil {
		secret = map[string]string{}
	}
	items := v.Items
	if items == nil {
		items = []any{}
	}
	now := v.Now
	if now.IsZero() {
		now = time.Now().UTC()
	}
	return map[string]any{
		"msg": v.Msg, "state": state, "secret": secret, "resp": v.Resp, "items": items, "now": now,
	}
}

var (
	envOnce sync.Once
	env     *cel.Env
	errEnv  error
)

// Env is the shared CEL environment.
func Env() (*cel.Env, error) {
	envOnce.Do(func() {
		env, errEnv = cel.NewEnv(
			cel.Variable("msg", cel.DynType),
			cel.Variable("state", cel.MapType(cel.StringType, cel.DynType)),
			cel.Variable("secret", cel.MapType(cel.StringType, cel.StringType)),
			cel.Variable("resp", cel.DynType),
			cel.Variable("items", cel.ListType(cel.DynType)),
			cel.Variable("now", cel.TimestampType),
			cel.OptionalTypes(),
			ext.Strings(), ext.Math(), ext.Lists(), ext.Encoders(), ext.Sets(),
		)
	})
	return env, errEnv
}

// CompileError is a CEL compile problem with its 1-based position in the expression.
type CompileError struct {
	Position int
	Message  string
}

func (e *CompileError) Error() string { return fmt.Sprintf("at %d: %s", e.Position, e.Message) }

// Program is one compiled expression.
type Program struct {
	src     string
	program cel.Program
	secrets []string
}

// Source is the expression's text.
func (p *Program) Source() string { return p.src }

// Secrets lists the secret names the expression reads.
func (p *Program) Secrets() []string { return p.secrets }

// Compile parses and checks one expression.
func Compile(src string) (*Program, error) {
	e, err := Env()
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(src) == "" {
		return nil, &CompileError{Position: 1, Message: "empty expression"}
	}
	checked, iss := e.Compile(src)
	if iss != nil && iss.Err() != nil {
		first := iss.Errors()[0]
		return nil, &CompileError{Position: offsetOf(src, first.Location.Line(), first.Location.Column()), Message: hinted(first.Message)}
	}
	program, err := e.Program(checked, cel.CostLimit(CostLimit), cel.InterruptCheckFrequency(100))
	if err != nil {
		return nil, &CompileError{Position: 1, Message: err.Error()}
	}
	return &Program{src: src, program: program, secrets: secretRefs(checked.NativeRep().Expr())}, nil
}

func offsetOf(src string, line, column int) int {
	if line <= 1 {
		return column + 1
	}
	offset := 0
	for i, text := range strings.Split(src, "\n") {
		if i == line-1 {
			return offset + column + 1
		}
		offset += len(text) + 1
	}
	return column + 1
}

// secretRefs finds `secret.x` and `secret["x"]`.
func secretRefs(root ast.Expr) []string {
	seen := map[string]bool{}
	var names []string
	add := func(name string) {
		if !seen[name] {
			seen[name] = true
			names = append(names, name)
		}
	}
	ast.PreOrderVisit(root, ast.NewExprVisitor(func(e ast.Expr) {
		switch e.Kind() {
		case ast.SelectKind:
			sel := e.AsSelect()
			if sel.Operand().Kind() == ast.IdentKind && sel.Operand().AsIdent() == "secret" {
				add(sel.FieldName())
			}
		case ast.CallKind:
			call := e.AsCall()
			if call.FunctionName() == "_[_]" && len(call.Args()) == 2 {
				op, key := call.Args()[0], call.Args()[1]
				if op.Kind() == ast.IdentKind && op.AsIdent() == "secret" && key.Kind() == ast.LiteralKind {
					if s, ok := key.AsLiteral().Value().(string); ok {
						add(s)
					}
				}
			}
		}
	}))
	return names
}

// ReadsSecretAtAll reports whether the expression touches `secret` in any way (including `secret[x]`).
func ReadsSecretAtAll(src string) bool {
	e, err := Env()
	if err != nil {
		return false
	}
	parsed, iss := e.Parse(src)
	if iss != nil && iss.Err() != nil {
		return false
	}
	found := false
	ast.PreOrderVisit(parsed.NativeRep().Expr(), ast.NewExprVisitor(func(x ast.Expr) {
		if x.Kind() == ast.IdentKind && x.AsIdent() == "secret" {
			found = true
		}
	}))
	return found
}

// ErrRuntime wraps an evaluation failure (missing field, wrong type, cost limit).
var ErrRuntime = errors.New("cel runtime error")

// Eval evaluates the program and converts the result to plain JSON values.
func (p *Program) Eval(v Vars) (any, error) {
	out, _, err := p.program.Eval(v.activation())
	if err != nil {
		return nil, fmt.Errorf("%w: %s: %v%s", ErrRuntime, p.src, err, missingKeyHint(err.Error(), p.src, v))
	}
	return toJSON(out)
}

// Bool evaluates the program as a condition.
func (p *Program) Bool(v Vars) (bool, error) {
	out, err := p.Eval(v)
	if err != nil {
		return false, err
	}
	b, ok := out.(bool)
	if !ok {
		return false, fmt.Errorf("%w: %s: expected bool, got %T", ErrRuntime, p.src, out)
	}
	return b, nil
}
