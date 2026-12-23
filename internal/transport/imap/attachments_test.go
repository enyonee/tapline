package imap

import (
	"bytes"
	"context"
	"encoding/base64"
	"fmt"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	goimap "github.com/emersion/go-imap/v2"

	"github.com/enyonee/tapline/internal/api"
	"github.com/enyonee/tapline/internal/conn"
	"github.com/enyonee/tapline/internal/testkit"
)

func wrapped(raw []byte) string {
	text := base64.StdEncoding.EncodeToString(raw)
	var out strings.Builder
	for len(text) > 76 {
		out.WriteString(text[:76] + "\r\n")
		text = text[76:]
	}
	return out.String() + text + "\r\n"
}

func (m *mailServer) deliverRaw(t *testing.T, raw string) {
	t.Helper()
	if _, err := m.user.Append("INBOX", literal{bytes.NewReader([]byte(raw))}, &goimap.AppendOptions{}); err != nil {
		t.Fatal(err)
	}
}

// The letter's attachments travel with its event as files; one over the limit is listed without content.
func TestIMAPLetterAttachmentsAreEventFiles(t *testing.T) {
	m := newMailServer(t)
	report := []byte("%PDF-1.7 quarterly report\x00\x01\x02")
	huge := bytes.Repeat([]byte{0xAB}, AttachmentMaxBytes+1)
	raw := "From: Alice <alice@example.org>\r\nTo: agent@example.com\r\nSubject: report\r\nMessage-ID: <report@example.org>\r\n" +
		"MIME-Version: 1.0\r\nContent-Type: multipart/mixed; boundary=\"b1\"\r\n\r\n" +
		"--b1\r\nContent-Type: text/plain; charset=utf-8\r\n\r\nSee the report attached\r\n" +
		"--b1\r\nContent-Type: application/pdf\r\nContent-Disposition: attachment; filename=\"report.pdf\"\r\nContent-Transfer-Encoding: base64\r\n\r\n" +
		wrapped(report) +
		"--b1\r\nContent-Type: text/plain\r\nContent-Disposition: inline; filename=\"note.txt\"\r\nContent-Transfer-Encoding: quoted-printable\r\n\r\nnote =3D ok\r\n" +
		"--b1\r\nContent-Type: application/octet-stream\r\nContent-Disposition: attachment; filename=\"dump.bin\"\r\nContent-Transfer-Encoding: base64\r\n\r\n" +
		wrapped(huge) +
		"--b1--\r\n"
	m.deliverRaw(t, raw)
	sink := testkit.NewSink()
	stop := start(m.env(t, "app-password-1", map[string]any{UIDValidityKey: int64(1), LastUIDKey: int64(0)}, sink))
	testkit.Eventually(t, 3*time.Second, "the letter", func() bool { return len(sink.IDs()) == 1 })
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	files := sink.Events[0].Files
	if len(files) != 3 {
		t.Fatalf("files %+v", files)
	}
	want := []api.File{
		{Name: "report.pdf", ContentType: "application/pdf", Bytes: int64(len(report)), Content: base64.StdEncoding.EncodeToString(report)},
		{Name: "note.txt", ContentType: "text/plain", Bytes: int64(len("note = ok")), Content: base64.StdEncoding.EncodeToString([]byte("note = ok"))},
	}
	for i, w := range want {
		if files[i] != w {
			t.Fatalf("file %d: %+v, want %+v", i, files[i], w)
		}
	}
	if big := files[2]; big.Name != "dump.bin" || big.Content != "" || big.Omitted != OmittedTooLarge || big.Bytes < AttachmentMaxBytes {
		t.Fatalf("the large file %+v", big)
	}
}

// The preview is the letter's text: its text/plain part decoded, or the text of text/html when there is no
// plain part, never the raw MIME body with its boundaries and headers.
func TestIMAPPreviewIsTheLetterText(t *testing.T) {
	m := newMailServer(t)
	m.deliverRaw(t, "From: Alice <alice@example.org>\r\nTo: agent@example.com\r\nSubject: plain\r\nMessage-ID: <plain@example.org>\r\n"+
		"MIME-Version: 1.0\r\nContent-Type: multipart/mixed; boundary=\"outer\"\r\n\r\n"+
		"--outer\r\nContent-Type: multipart/alternative; boundary=\"alt\"\r\n\r\n"+
		"--alt\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Transfer-Encoding: quoted-printable\r\n\r\n"+
		"=D0=9F=D1=80=D0=B8=D0=B2=D0=B5=D1=82, total =3D 5\r\n"+
		"--alt\r\nContent-Type: text/html; charset=utf-8\r\n\r\n<p>HTML twin</p>\r\n"+
		"--alt--\r\n"+
		"--outer\r\nContent-Type: application/pdf\r\nContent-Disposition: attachment; filename=\"a.pdf\"\r\nContent-Transfer-Encoding: base64\r\n\r\n"+
		wrapped([]byte("%PDF"))+"--outer--\r\n")
	m.deliverRaw(t, "From: Alice <alice@example.org>\r\nTo: agent@example.com\r\nSubject: html\r\nMessage-ID: <html@example.org>\r\n"+
		"MIME-Version: 1.0\r\nContent-Type: text/html; charset=utf-8\r\nContent-Transfer-Encoding: base64\r\n\r\n"+
		wrapped([]byte("<html><head><style>p{color:red}</style></head><body><p>Hello &amp; welcome</p><br>second line</body></html>")))
	sink := testkit.NewSink()
	stop := start(m.env(t, "app-password-1", map[string]any{UIDValidityKey: int64(1), LastUIDKey: int64(0)}, sink))
	testkit.Eventually(t, 3*time.Second, "the letters", func() bool { return len(sink.IDs()) == 2 })
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	if got := sink.Events[0].Data["preview"]; got != "Привет, total = 5" {
		t.Fatalf("plain preview %q", got)
	}
	if got := sink.Events[1].Data["preview"]; got != "Hello & welcome\nsecond line" {
		t.Fatalf("html preview %q", got)
	}
}

// failingSink refuses the Store call number failOn once, like an API that went down between two portions.
type failingSink struct {
	*testkit.Sink
	calls, failOn int
}

func (f *failingSink) Store(ctx context.Context, events []api.Event, stateAfter map[string]any) (api.EventsAnswer, error) {
	f.calls++
	if f.calls == f.failOn {
		return api.EventsAnswer{}, conn.Fail(conn.CodeClosedBySource, "the API is down")
	}
	return f.Sink.Store(ctx, events, stateAfter)
}

func letterWithFile(subject, name string, content []byte) string {
	return "From: Alice <alice@example.org>\r\nTo: agent@example.com\r\nSubject: " + subject + "\r\nMessage-ID: <" + subject + "@example.org>\r\n" +
		"MIME-Version: 1.0\r\nContent-Type: multipart/mixed; boundary=\"b1\"\r\n\r\n" +
		"--b1\r\nContent-Type: text/plain; charset=utf-8\r\n\r\nSee attached\r\n" +
		"--b1\r\nContent-Type: application/octet-stream\r\nContent-Disposition: attachment; filename=\"" + name + "\"\r\nContent-Transfer-Encoding: base64\r\n\r\n" +
		wrapped(content) + "--b1--\r\n"
}

// A batch of letters with large attachments goes to the API in portions of at most
// StoreChunkBytes, the cursor after each stored portion; when the second portion fails, the first stays stored and
// the restart sends only the rest.
func TestIMAPLargeLettersStoredInPortions(t *testing.T) {
	m := newMailServer(t)
	content := bytes.Repeat([]byte{0x5A, 0xC3, 0x01}, 400*1024/3)
	for i := 1; i <= 6; i++ {
		m.deliverRaw(t, letterWithFile(fmt.Sprintf("big%d", i), fmt.Sprintf("file%d.bin", i), content))
	}
	sink := &failingSink{Sink: testkit.NewSink(), failOn: 2}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	env := m.env(t, "app-password-1", map[string]any{UIDValidityKey: int64(1), LastUIDKey: int64(0)}, sink.Sink)
	env.Sink = sink
	err := Run(ctx, env)
	if f := conn.AsFailure(err); f == nil || f.Code != conn.CodeClosedBySource {
		t.Fatalf("the failed portion: %v", err)
	}
	stored := strings.Join(sink.IDs(), ",")
	if stored != "1:1,1:2,1:3" || sink.LastState()[LastUIDKey] != int64(3) {
		t.Fatalf("after the failure: events %s state %+v", stored, sink.LastState())
	}

	stop := start(m.env(t, "app-password-1", sink.LastState(), sink.Sink))
	testkit.Eventually(t, 10*time.Second, "the rest of the batch", func() bool { return len(sink.IDs()) == 6 })
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	if ids := strings.Join(sink.IDs(), ","); ids != "1:1,1:2,1:3,1:4,1:5,1:6" || sink.Dups != 0 {
		t.Fatalf("events %s dups %d", ids, sink.Dups)
	}
	if state := sink.LastState(); state[LastUIDKey] != int64(6) {
		t.Fatalf("state %+v", state)
	}
	batches := sink.BatchSizes()
	at := 0
	for _, n := range batches {
		total := 0
		for _, e := range sink.Events[at : at+n] {
			total += eventBytes(e)
			if len(e.Files) != 1 || e.Files[0].Content == "" {
				t.Fatalf("event %s files %+v", e.ID, e.Files)
			}
		}
		if n > 0 && total > StoreChunkBytes {
			t.Fatalf("a portion of %d bytes, batches %v", total, batches)
		}
		at += n
	}
	if len(batches) < 2 {
		t.Fatalf("batches %v", batches)
	}
}

// A part without Content-Disposition but with `name` in Content-Type is a file; the text/plain
// part without a name stays the letter's body.
func TestIMAPNamedPartWithoutDispositionIsFile(t *testing.T) {
	m := newMailServer(t)
	scan := []byte("\x89PNG\r\n\x1a\nscan")
	m.deliverRaw(t, "From: Alice <alice@example.org>\r\nTo: agent@example.com\r\nSubject: fwd\r\nMessage-ID: <fwd@example.org>\r\n"+
		"MIME-Version: 1.0\r\nContent-Type: multipart/mixed; boundary=\"b1\"\r\n\r\n"+
		"--b1\r\nContent-Type: text/plain; charset=utf-8\r\n\r\nForwarded scan\r\n"+
		"--b1\r\nContent-Type: image/png; name=\"scan.png\"\r\nContent-Transfer-Encoding: base64\r\n\r\n"+
		wrapped(scan)+"--b1--\r\n")
	sink := testkit.NewSink()
	stop := start(m.env(t, "app-password-1", map[string]any{UIDValidityKey: int64(1), LastUIDKey: int64(0)}, sink))
	testkit.Eventually(t, 3*time.Second, "the letter", func() bool { return len(sink.IDs()) == 1 })
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	e := sink.Events[0]
	want := api.File{Name: "scan.png", ContentType: "image/png", Bytes: int64(len(scan)), Content: base64.StdEncoding.EncodeToString(scan)}
	if len(e.Files) != 1 || e.Files[0] != want {
		t.Fatalf("files %+v", e.Files)
	}
	if e.Data["preview"] != "Forwarded scan" {
		t.Fatalf("preview %q", e.Data["preview"])
	}
}

// A long file name is cut to FileNameMaxUnits keeping its extension.
func TestIMAPLongFileNameKeepsExtension(t *testing.T) {
	m := newMailServer(t)
	long := strings.Repeat("отчёт-", 60) + ".pdf"
	m.deliverRaw(t, letterWithFile("long", long, []byte("%PDF")))
	sink := testkit.NewSink()
	stop := start(m.env(t, "app-password-1", map[string]any{UIDValidityKey: int64(1), LastUIDKey: int64(0)}, sink))
	testkit.Eventually(t, 3*time.Second, "the letter", func() bool { return len(sink.IDs()) == 1 })
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	f := sink.Events[0].Files[0]
	if units(f.Name) != FileNameMaxUnits || !strings.HasSuffix(f.Name, ".pdf") || !strings.HasPrefix(f.Name, "отчёт-") || f.Content == "" {
		t.Fatalf("file %+v (%d units)", f, units(f.Name))
	}
	if got := shortName(strings.Repeat("😀", 80) + ".tar.gz"); units(got) > FileNameMaxUnits || !strings.HasSuffix(got, ".gz") || !utf8.ValidString(got) {
		t.Fatalf("surrogate pairs: %q", got)
	}
}

// An event over the API's limit after it is built loses the contents of its largest files,
// listed total_too_large, instead of the whole letter being dropped.
func TestIMAPOversizedEventKeepsLetter(t *testing.T) {
	content := func(n int) string { return base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{1}, n)) }
	event := api.Event{ID: "1:1", Type: "email.received", Data: map[string]any{"subject": strings.Repeat("<", 60*1024)}}
	for i := 0; i < AttachmentsMaxCount; i++ {
		event.Files = append(event.Files, api.File{Name: strings.Repeat("\"", FileNameMaxUnits), ContentType: "application/octet-stream", Bytes: 1, Content: content(18 * 1024)})
	}
	event.Files[5].Content, event.Files[5].Bytes = content(200*1024), 200*1024
	if eventBytes(event) <= api.EventMaxBytes {
		t.Fatalf("the fixture is not over the limit: %d", eventBytes(event))
	}
	fit(&event)
	if n := eventBytes(event); n > api.EventMaxBytes-eventReserve {
		t.Fatalf("still %d bytes", n)
	}
	if f := event.Files[5]; f.Content != "" || f.Omitted != OmittedTotalTooLarge || f.Bytes != 200*1024 {
		t.Fatalf("the largest file %+v", f)
	}
	kept := 0
	for _, f := range event.Files {
		if f.Content != "" {
			kept++
		} else if f.Omitted != OmittedTotalTooLarge {
			t.Fatalf("file %+v", f)
		}
	}
	if kept == 0 || len(event.Files) != AttachmentsMaxCount || event.Data["subject"] == nil {
		t.Fatalf("kept %d of %d", kept, len(event.Files))
	}
}
