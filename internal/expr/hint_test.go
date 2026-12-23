package expr

import (
	"fmt"
	"strings"
	"testing"
)

func TestFunctionsListedCompile(t *testing.T) {
	for _, src := range []string{
		`has(msg.a) && size("ab") == 2 && "a" in ["a"] && "ab".matches("a") && "ab".startsWith("a") && "ab".endsWith("b")`,
		`"ab".contains("a") && int("1") == 1 && uint(1) == 1u && double(1) == 1.0 && string(1) == "1" && bool("true")`,
		`bytes("a") == b"a" && timestamp("2026-01-01T00:00:00Z") < now && duration("1s") > duration("0s") && type(dyn(1)) == int`,
		`[1].all(x, x > 0) && [1].exists(x, x > 0) && [1].exists_one(x, x > 0) && [1].map(x, x)[0] == 1 && size([1].filter(x, x > 0)) == 1`,
		`"ab".charAt(0) == "a" && "ab".indexOf("b") == 1 && "ab".lastIndexOf("b") == 1 && "A".lowerAscii() == "a" && "a".upperAscii() == "A"`,
		`"ab".replace("a", "b") == "bb" && "a,b".split(",")[0] == "a" && "ab".substring(1) == "b" && " a".trim() == "a"`,
		`["a"].join(",") == "a" && "ab".reverse() == "ba" && strings.quote("a") != "" && "%s".format(["a"]) == "a"`,
		`math.abs(-1) == 1 && math.ceil(1.2) == 2.0 && math.floor(1.2) == 1.0 && math.round(1.2) == 1.0 && math.trunc(1.2) == 1.0`,
		`math.sign(-1) == -1 && math.greatest(1, 2) == 2 && math.least(1, 2) == 1 && math.sqrt(4) == 2.0 && !math.isNaN(1.0) && !math.isInf(1.0)`,
		`[[1]].flatten() == [1] && [1, 2].slice(0, 1) == [1] && [1, 1].distinct() == [1] && [2, 1].sort() == [1, 2]`,
		`[2, 1].sortBy(x, x) == [1, 2] && lists.range(2) == [0, 1] && sets.contains([1], [1]) && sets.intersects([1], [1]) && sets.equivalent([1], [1])`,
		`base64.decode(base64.encode(b"a")) == b"a" && msg.?a.orValue(1) == 1 && !msg.?a.hasValue() && !{"a": 1}[?"b"].hasValue()`,
	} {
		if _, err := Compile(src); err != nil {
			t.Errorf("%s: %v", src, err)
		}
	}
}

func TestUnknownFunctionNamesTheMathOne(t *testing.T) {
	_, err := Compile(`abs(msg.x) > 1`)
	if err == nil || !strings.Contains(err.Error(), "use math.abs(x)") || !strings.Contains(err.Error(), "math.greatest") {
		t.Fatalf("got %v", err)
	}
}

func TestMissingKeyHint(t *testing.T) {
	p, err := Compile("msg.wiki")
	if err != nil {
		t.Fatal(err)
	}
	_, err = p.Eval(Vars{Msg: map[string]any{"data": map[string]any{"a": 1}, "event": "x"}})
	if err == nil || !strings.Contains(err.Error(), "msg keys: [data, event]") || !strings.Contains(err.Error(), "msg.data") {
		t.Fatalf("no hint: %v", err)
	}
	big := map[string]any{}
	for i := 0; i < 30; i++ {
		big[fmt.Sprintf("k%02d", i)] = i
	}
	q, _ := Compile("resp.Valute")
	_, err = q.Eval(Vars{Resp: big})
	if err == nil || !strings.Contains(err.Error(), "and 10 more") || strings.Contains(err.Error(), "msg keys") {
		t.Fatalf("bad: %v", err)
	}
}

func TestMissingKeyHintPollMsgNull(t *testing.T) {
	p, _ := Compile("msg.Valute")
	_, err := p.Eval(Vars{Resp: map[string]any{"Date": "x", "Valute": 1}})
	if err == nil || !strings.Contains(err.Error(), "resp keys: [Date, Valute]") {
		t.Fatalf("no resp keys: %v", err)
	}
}
